package com.db.course.crowd.service.impl;

import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.common.dto.ExpandRequest;
import com.db.course.common.entity.BenchmarkHistory;
import com.db.course.common.utils.JsonUtils;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.AdCreativeReadService;
import com.db.course.crowd.service.BenchmarkHistoryService;
import com.db.course.crowd.service.BenchmarkStressService;
import com.db.course.crowd.service.CrowdQueryService;
import com.db.course.crowd.service.GraphQueryService;
import com.db.course.crowd.service.RecQueryService;
import com.db.course.crowd.service.TargetedAdService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Default {@link BenchmarkStressService} implementation. Picks the right service
 * bean by name from the injected maps (bean names come from Task 2's @Service("xxx-yyy")
 * annotations), runs N iterations with one warmup, then computes latency statistics
 * and persists a single aggregated {@link BenchmarkHistory} record.
 *
 * <p>Errors during iterations are counted but do not abort the run, mirroring how
 * tools like wrk/jmeter report partial-failure stress tests.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BenchmarkStressServiceImpl implements BenchmarkStressService {

    private static final List<String> VALID_BACKENDS = Arrays.asList(
            "crowd-hbase", "crowd-mysql",
            "rec-hbase", "rec-mysql",
            "graph-neo4j", "graph-mysql",
            "ad-mongo", "ad-mysql-json",
            "targeted-ad-polyglot", "targeted-ad-mysql");

    private static final int ITERATIONS_MIN = 1;
    private static final int ITERATIONS_MAX = 1000;

    private final Map<String, CrowdQueryService> crowdQueryServices;
    private final Map<String, RecQueryService> recQueryServices;
    private final Map<String, GraphQueryService> graphQueryServices;
    private final Map<String, AdCreativeReadService> adReadServices;
    private final Map<String, TargetedAdService> targetedAdServices;
    private final CrowdMetrics crowdMetrics;
    private final BenchmarkHistoryService benchmarkHistoryService;

    @Override
    public BenchmarkStressResult run(BenchmarkStressRequest request) {
        validate(request);
        String backend = request.getBackend();
        int iterations = request.getIterations();
        log.info("Stress test starting: backend={} iterations={} crowdId={} userId={}",
                backend, iterations, request.getCrowdId(), request.getUserId());

        // warmup (not counted) — ignores failure so the first cold-cache miss
        // doesn't dominate the percentile distribution
        try {
            invokeOnce(backend, request);
        } catch (Exception e) {
            log.warn("Warmup failed (ignored): {}", e.getMessage());
        }

        List<Long> latencies = new ArrayList<>(iterations);
        int errors = 0;
        String operation = operationForBackend(backend);
        // targeted-ad-* 的 metric backend tag 用策略名(polyglot/mysql),与 impl 内部分阶段
        // 埋点的 backend 一致,Grafana 才能直接对比两套全链路。
        String metricBackend = backend.startsWith("targeted-ad-")
                ? backend.substring("targeted-ad-".length()) : backend;
        for (int i = 0; i < iterations; i++) {
            long t0 = System.nanoTime();
            try {
                invokeOnce(backend, request);
                long latencyMs = (System.nanoTime() - t0) / 1_000_000L;
                latencies.add(latencyMs);
                crowdMetrics.recordStressTest(backend, latencyMs);
                // Also record into crowd_query_duration_seconds (the Grafana-facing metric)
                // so histogram_quantile / avg panels have data from the main traffic source.
                crowdMetrics.recordQuery(metricBackend, operation, latencyMs);
            } catch (Exception e) {
                errors++;
                log.debug("Iteration {} failed: {}", i, e.getMessage());
            }
        }

        BenchmarkStressResult result = computeStats(backend, iterations, errors, latencies);
        saveHistory(request, result);
        log.info("Stress test done: backend={} p50={}ms p95={}ms errors={}/{}",
                backend, result.getP50(), result.getP95(), errors, iterations);
        return result;
    }

    private void validate(BenchmarkStressRequest req) {
        if (req == null) {
            throw new IllegalArgumentException("request must not be null");
        }
        if (req.getBackend() == null || !VALID_BACKENDS.contains(req.getBackend())) {
            throw new IllegalArgumentException(
                    "Unknown backend: " + req.getBackend() + ". Valid: " + VALID_BACKENDS);
        }
        if (req.getIterations() < ITERATIONS_MIN || req.getIterations() > ITERATIONS_MAX) {
            throw new IllegalArgumentException(
                    "iterations must be in [" + ITERATIONS_MIN + ", " + ITERATIONS_MAX
                            + "], got " + req.getIterations());
        }
        boolean isRec = req.getBackend().startsWith("rec-");
        boolean isTargetedAd = req.getBackend().startsWith("targeted-ad-");
        if (isRec && (req.getUserId() == null || req.getUserId().isEmpty())) {
            throw new IllegalArgumentException("user_id required for rec-* backends");
        }
        if (isTargetedAd && (req.getUserId() == null || req.getUserId().isEmpty())) {
            throw new IllegalArgumentException("user_id required for targeted-ad-* backends");
        }
        if (!isRec && !isTargetedAd && (req.getCrowdId() == null || req.getCrowdId().isEmpty())) {
            throw new IllegalArgumentException("crowd_id required for non-rec / non-targeted-ad backends");
        }
    }

    private void invokeOnce(String backend, BenchmarkStressRequest req) {
        if (backend.startsWith("crowd-")) {
            CrowdQueryService svc = crowdQueryServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            svc.getCrowdById(req.getCrowdId(), 1, 1000);
            return;
        }
        if (backend.startsWith("rec-")) {
            RecQueryService svc = recQueryServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            svc.getRecommendations(req.getUserId(), 20, null, null);
            return;
        }
        if (backend.startsWith("graph-")) {
            GraphQueryService svc = graphQueryServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            ExpandRequest expandRequest = new ExpandRequest();
            expandRequest.setSeedCrowdId(req.getCrowdId());
            expandRequest.setExpandDepth(2);
            expandRequest.setLimit(1000);
            svc.expandCrowd(expandRequest);
            return;
        }
        if (backend.startsWith("ad-")) {
            AdCreativeReadService svc = adReadServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            svc.getCreative(req.getCrowdId());
            return;
        }
        if (backend.startsWith("targeted-ad-")) {
            // 端到端定向投放:查候选广告→成员判定→图扩展→计费,跑完整链路。
            TargetedAdService svc = targetedAdServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            svc.serveAd(req.getUserId(), req.getCity(), req.getMealTime());
            return;
        }
        throw new IllegalStateException("Unreachable: " + backend);
    }

    /** Map a backend identifier to the operation tag used in crowd_query_duration_seconds. */
    private static String operationForBackend(String backend) {
        if (backend.startsWith("crowd-")) return "get_crowd_by_id";
        if (backend.startsWith("rec-"))   return "get_recommendations";
        if (backend.startsWith("graph-")) return "expand_crowd";
        if (backend.startsWith("ad-"))    return "get_creative";
        if (backend.startsWith("targeted-ad-")) return "serve_targeted_ad";
        return "unknown";
    }

    public static BenchmarkStressResult computeStats(
            String backend, int iterations, int errors, List<Long> latencies) {
        if (latencies.isEmpty()) {
            return BenchmarkStressResult.builder()
                    .backend(backend).iterations(iterations).errors(errors)
                    .p50(0).p95(0).p99(0).min(0).max(0).avg(0).stddev(0)
                    .histogram(Map.of()).build();
        }
        List<Long> sorted = new ArrayList<>(latencies);
        sorted.sort(Long::compare);

        double p50 = percentile(sorted, 0.50);
        double p95 = percentile(sorted, 0.95);
        double p99 = percentile(sorted, 0.99);
        double min = sorted.get(0);
        double max = sorted.get(sorted.size() - 1);
        double avg = sorted.stream().mapToLong(Long::longValue).average().orElse(0);
        double variance = sorted.stream()
                .mapToDouble(v -> Math.pow(v - avg, 2))
                .average().orElse(0);
        double stddev = Math.sqrt(variance);

        Map<String, Integer> histogram = new LinkedHashMap<>();
        histogram.put("0-10ms", (int) sorted.stream().filter(v -> v < 10).count());
        histogram.put("10-50ms", (int) sorted.stream().filter(v -> v >= 10 && v < 50).count());
        histogram.put("50-100ms", (int) sorted.stream().filter(v -> v >= 50 && v < 100).count());
        histogram.put("100-500ms", (int) sorted.stream().filter(v -> v >= 100 && v < 500).count());
        histogram.put("500ms+", (int) sorted.stream().filter(v -> v >= 500).count());

        return BenchmarkStressResult.builder()
                .backend(backend).iterations(iterations).errors(errors)
                .p50(p50).p95(p95).p99(p99)
                .min(min).max(max).avg(avg).stddev(stddev)
                .histogram(histogram)
                .build();
    }

    static double percentile(List<Long> sorted, double quantile) {
        if (sorted.isEmpty()) return 0;
        int n = sorted.size();
        double pos = quantile * (n - 1);
        int lo = (int) Math.floor(pos);
        int hi = (int) Math.ceil(pos);
        if (lo == hi) return sorted.get(lo);
        double frac = pos - lo;
        return sorted.get(lo) + frac * (sorted.get(hi) - sorted.get(lo));
    }

    private void saveHistory(BenchmarkStressRequest request, BenchmarkStressResult result) {
        try {
            Map<String, Object> summary = new LinkedHashMap<>();
            summary.put("p50", result.getP50());
            summary.put("p95", result.getP95());
            summary.put("p99", result.getP99());
            summary.put("min", result.getMin());
            summary.put("max", result.getMax());
            summary.put("avg", result.getAvg());
            summary.put("stddev", result.getStddev());
            summary.put("errors", result.getErrors());
            summary.put("iterations", result.getIterations());
            summary.put("histogram", result.getHistogram());

            BenchmarkHistory history = BenchmarkHistory.builder()
                    .crowdId(request.getCrowdId())
                    .backend(result.getBackend())
                    .operation("stress")
                    .latencyMs((long) result.getP50())
                    .summaryJson(JsonUtils.toJson(summary))
                    .runTime(LocalDateTime.now())
                    .build();
            benchmarkHistoryService.save(history);
        } catch (Exception e) {
            log.warn("Failed to save benchmark history", e);
        }
    }
}
