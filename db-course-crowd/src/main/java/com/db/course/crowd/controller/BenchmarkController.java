package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.BenchmarkItem;
import com.db.course.common.dto.BenchmarkResult;
import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.BenchmarkStressService;
import com.db.course.crowd.service.CrowdQueryService;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.ApplicationContext;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.*;

import com.db.course.common.entity.BenchmarkHistory;
import com.db.course.crowd.service.BenchmarkHistoryService;

/**
 * Benchmark controller for comparing storage backend performance.
 * <p>
 * This controller uses {@link ApplicationContext#getBeansOfType(Class)} to
 * discover ALL registered {@link CrowdQueryService} implementations and runs
 * the same query against each one, returning comparative latency metrics.
 * Instrumented with Micrometer Timer for Prometheus metrics export.
 * <p>
 * When running with the default profile (hbase), only the HBase implementation
 * is available. To compare multiple backends simultaneously:
 * <pre>
 *   --spring.profiles.active=hbase,mysql
 * </pre>
 */
@Slf4j
@RestController
@RequestMapping("/api/benchmark")
@RequiredArgsConstructor
public class BenchmarkController {

    private final ApplicationContext applicationContext;
    private final CrowdMetrics crowdMetrics;
    private final BenchmarkHistoryService benchmarkHistoryService;
    private final BenchmarkStressService benchmarkStressService;

    /**
     * Run a crowd query benchmark against ALL registered CrowdQueryService implementations.
     * <p>
     * Each backend is tested with the same crowd_id, page, and size parameters,
     * and the latency is recorded for comparison.
     *
     * @param crowdId the crowd packet ID to query
     * @param page    page number (default 1)
     * @param size    page size (default 1000)
     * @return benchmark results with comparative metrics
     */
    @GetMapping("/crowd-query")
    public ApiResponse<BenchmarkResult> benchmarkCrowdQuery(
            @RequestParam("crowd_id") String crowdId,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "1000") int size) {

        // Discover ALL registered CrowdQueryService beans in the context
        Map<String, CrowdQueryService> services = applicationContext.getBeansOfType(CrowdQueryService.class);

        if (services.isEmpty()) {
            return ApiResponse.fail("No CrowdQueryService implementations found. " +
                    "Activate at least one profile (hbase, mysql)");
        }

        log.info("Benchmark: Found {} CrowdQueryService implementation(s): {}",
                services.size(), services.keySet());

        List<BenchmarkItem> benchmarks = new ArrayList<>();
        Map<String, String> summary = new LinkedHashMap<>();

        for (Map.Entry<String, CrowdQueryService> entry : services.entrySet()) {
            String beanName = entry.getKey();
            CrowdQueryService service = entry.getValue();

            BenchmarkItem.BenchmarkItemBuilder itemBuilder = BenchmarkItem.builder()
                    .operation("get_crowd_by_id")
                    .page(page)
                    .size(size);

            try {
                // Use Micrometer Timer.Sample for precision + Prometheus export
                Timer.Sample sample = crowdMetrics.startQueryTimer();
                CrowdQueryResponse response = service.getCrowdById(crowdId, page, size);
                long elapsed = crowdMetrics.stopQueryTimer(sample, beanName, "get_crowd_by_id");

                String backend = response.getBackend() != null ? response.getBackend() : beanName;

                // Also record to the benchmark-specific timer
                crowdMetrics.recordBenchmark(crowdId, backend, elapsed / 1_000_000L, response.getUsers() != null ? response.getUsers().size() : 0);

                benchmarks.add(itemBuilder
                        .backend(backend)
                        .latencyMs(elapsed / 1_000_000L)
                        .status("success")
                        .build());

                log.info("[BENCHMARK RESULT] backend={} crowdId={} page={} size={} latency_ms={}",
                        backend, crowdId, page, size, elapsed / 1_000_000L);

            } catch (Exception e) {
                String backend = extractBackendFromBeanName(beanName);
                benchmarks.add(itemBuilder
                        .backend(backend)
                        .latencyMs(-1L)
                        .status("error: " + e.getMessage())
                        .build());

                log.error("[BENCHMARK ERROR] backend={} crowdId={}: {}",
                        backend, crowdId, e.getMessage());
            }
        }

        // Build summary with speedup comparisons if multiple backends succeeded
        if (benchmarks.size() >= 2) {
            Map<String, Long> latencyMap = new HashMap<>();
            for (BenchmarkItem item : benchmarks) {
                if ("success".equals(item.getStatus()) && item.getLatencyMs() > 0) {
                    latencyMap.put(item.getBackend(), item.getLatencyMs());
                }
            }

            if (latencyMap.size() >= 2) {
                List<Map.Entry<String, Long>> sorted = new ArrayList<>(latencyMap.entrySet());
                sorted.sort(Map.Entry.comparingByValue());

                String fastest = sorted.get(0).getKey();
                long fastestLatency = sorted.get(0).getValue();

                for (int i = 1; i < sorted.size(); i++) {
                    String slower = sorted.get(i).getKey();
                    long slowerLatency = sorted.get(i).getValue();
                    if (slowerLatency > 0 && fastestLatency > 0) {
                        double speedup = (double) slowerLatency / fastestLatency;
                        summary.put(fastest + "_vs_" + slower + "_speedup",
                                String.format("%.1fx", speedup));
                    }
                }
            }
        }

        BenchmarkResult result = BenchmarkResult.builder()
                .benchmarks(benchmarks)
                .summary(summary.isEmpty() ? null : summary)
                .build();

        // Persist benchmark results to history
        try {
            benchmarkHistoryService.saveBenchmarkResults(crowdId, benchmarks, summary);
        } catch (Exception e) {
            log.warn("Failed to save benchmark history: {}", e.getMessage());
        }

        return ApiResponse.ok(result);
    }

    /**
     * Stress test a single backend N times. The X-Storage-Backend header picks
     * which backend (e.g. "crowd-hbase", "rec-mysql", "graph-neo4j").
     * Returns p50/p95/p99/min/max/avg/stddev + histogram.
     */
    @PostMapping("/stress")
    public ApiResponse<BenchmarkStressResult> stress(
            @RequestHeader("X-Storage-Backend") String backend,
            @RequestBody BenchmarkStressRequest request) {
        request.setBackend(backend);
        try {
            BenchmarkStressResult result = benchmarkStressService.run(request);
            return ApiResponse.ok(result);
        } catch (IllegalArgumentException e) {
            return ApiResponse.fail(e.getMessage());
        }
    }

    /**
     * Get recent benchmark history.
     */
    @GetMapping("/history")
    public ApiResponse<List<BenchmarkHistory>> getBenchmarkHistory() {
        log.debug("Get benchmark history");
        List<BenchmarkHistory> history = benchmarkHistoryService.listRecent(50);
        return ApiResponse.ok(history);
    }

    /**
     * Extract a readable backend name from the Spring bean name.
     */
    private String extractBackendFromBeanName(String beanName) {
        if (beanName == null) {
            return "unknown";
        }
        String lower = beanName.toLowerCase();
        if (lower.contains("hbase")) return "hbase";
        if (lower.contains("mysql")) return "mysql";
        if (lower.contains("neo4j")) return "neo4j";
        if (lower.contains("mongo")) return "mongo";
        return beanName;
    }
}
