package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.CrowdMeta;
import com.db.course.common.utils.GzipUtils;
import com.db.course.common.utils.JsonUtils;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.CrowdCacheService;
import com.db.course.crowd.service.CrowdQueryService;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Controller for crowd packet query and export operations.
 * Instrumented with Micrometer Timer/Counter for Prometheus metrics export.
 * <p>
 * Endpoints:
 * <ul>
 *   <li>GET /api/crowd/list — Paginated crowd metadata list</li>
 *   <li>GET /api/crowd/{crowdId} — Paginated crowd user query</li>
 *   <li>POST /api/crowd/export — Export crowd users (triggers cache)</li>
 *   <li>GET /api/crowd/download/{id}.csv — Download cached export file</li>
 *   <li>POST /api/crowd/cache/warmup — Pre-warm Redis cache for hot crowds</li>
 * </ul>
 */
@Slf4j
@RestController
@RequestMapping("/api/crowd")
@RequiredArgsConstructor
public class CrowdController {

    private final CrowdQueryService crowdQueryService;
    private final CrowdCacheService crowdCacheService;
    private final CrowdMetrics crowdMetrics;
    private final CrowdMetaMapper crowdMetaMapper;

    /**
     * Paginated query of users within a crowd packet.
     *
     * @param crowdId the crowd packet ID
     * @param page    page number (1-based, default 1)
     * @param size    page size (default 100, max 10000)
     * @return paginated crowd user list
     */
    @GetMapping("/{crowdId}")
    public ApiResponse<CrowdQueryResponse> getCrowdById(
            @PathVariable String crowdId,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "100") int size) {

        Timer.Sample sample = crowdMetrics.startQueryTimer();
        CrowdQueryResponse response = crowdQueryService.getCrowdById(crowdId, page, size);
        crowdMetrics.stopQueryTimer(sample, response.getBackend(), "get_crowd_by_id");

        return ApiResponse.ok(response);
    }

    /**
     * Export a crowd packet. Checks Redis cache first, then queries backend.
     * Returns a download URL for the exported file.
     *
     * @param request map containing crowd_id and optional format (csv/json)
     * @return export result with download URL
     */
    @PostMapping("/export")
    public ApiResponse<Map<String, Object>> exportCrowd(@RequestBody Map<String, Object> request) {
        String crowdId = (String) request.get("crowd_id");
        String format = request.containsKey("format") ? (String) request.get("format") : "csv";

        if (crowdId == null || crowdId.isEmpty()) {
            return ApiResponse.fail("crowd_id is required");
        }

        Map<String, Object> result = new HashMap<>();

        // Step 1: Check Redis cache
        String cached = crowdCacheService.getCachedExport(crowdId);
        if (cached != null && !cached.isEmpty()) {
            crowdMetrics.recordCacheHit();
            log.info("Cache HIT for crowd export: crowdId={}", crowdId);
            result.put("download_url", "/api/crowd/download/" + crowdId + "." + format);
            result.put("user_count", 0); // unknown from cache string
            result.put("file_size_bytes", cached.length());
            result.put("backend", "hbase+cache");
            return ApiResponse.ok(result);
        }

        crowdMetrics.recordCacheMiss();

        // Step 2: Cache miss — query backend
        Timer.Sample exportSample = crowdMetrics.startQueryTimer();
        List<String> userIds = crowdQueryService.exportCrowdUsers(crowdId);
        long queryTime = crowdMetrics.stopQueryTimer(exportSample, "hbase", "export_crowd_users");

        // Step 3: Serialize and compress
        String json = JsonUtils.toJson(userIds);
        if (json == null) {
            return ApiResponse.fail("Failed to serialize crowd export data");
        }
        byte[] compressed = GzipUtils.compress(json);

        // Step 4: Store in cache
        if (compressed != null && compressed.length > 0) {
            crowdCacheService.cacheExportCompressed(crowdId, compressed);
        }

        log.info("Export complete: crowdId={}, users={}, queryTime={}ms, compressed={}bytes",
                crowdId, userIds.size(), queryTime / 1_000_000L, compressed != null ? compressed.length : 0);

        // Record export metrics
        crowdMetrics.recordExport("hbase", format, queryTime / 1_000_000L, userIds.size());

        result.put("download_url", "/api/crowd/download/" + crowdId + "." + format);
        result.put("user_count", userIds.size());
        result.put("file_size_bytes", compressed != null ? compressed.length : 0);
        result.put("backend", "hbase");

        return ApiResponse.ok(result);
    }

    /**
     * Download a cached export file as CSV.
     *
     * @param id the crowd packet ID (without .csv extension)
     * @return CSV file response
     */
    @GetMapping("/download/{id}.csv")
    public ResponseEntity<byte[]> downloadCsv(@PathVariable String id) {
        String cached = crowdCacheService.getCachedExport(id);

        if (cached == null) {
            return ResponseEntity.notFound().build();
        }

        // Try to decompress if stored as compressed bytes
        byte[] data;
        try {
            byte[] rawBytes = cached.getBytes(StandardCharsets.ISO_8859_1);
            String decompressed = GzipUtils.decompress(rawBytes);
            if (decompressed != null && !decompressed.isEmpty()) {
                // Parse JSON array and convert to CSV
                @SuppressWarnings("unchecked")
                List<String> userIds = JsonUtils.fromJson(decompressed, List.class);
                if (userIds != null) {
                    StringBuilder csv = new StringBuilder("user_id\n");
                    for (String uid : userIds) {
                        csv.append(uid).append("\n");
                    }
                    data = csv.toString().getBytes(StandardCharsets.UTF_8);
                } else {
                    data = decompressed.getBytes(StandardCharsets.UTF_8);
                }
            } else {
                data = cached.getBytes(StandardCharsets.UTF_8);
            }
        } catch (Exception e) {
            log.warn("Failed to decompress cached export for {}: {}", id, e.getMessage());
            data = cached.getBytes(StandardCharsets.UTF_8);
        }

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.parseMediaType("text/csv"));
        headers.setContentDispositionFormData("attachment", id + ".csv");
        headers.setContentLength(data.length);

        return ResponseEntity.ok().headers(headers).body(data);
    }

    /**
     * Pre-warm the Redis export cache for specified crowd IDs.
     * Called by DolphinScheduler after batch computation completes.
     *
     * @param request map containing list of crowd_ids or top_n count
     * @return status
     */
    @PostMapping("/cache/warmup")
    public ApiResponse<String> warmupCache(@RequestBody Map<String, Object> request) {
        @SuppressWarnings("unchecked")
        List<String> crowdIds = (List<String>) request.get("crowd_ids");

        if (crowdIds == null || crowdIds.isEmpty()) {
            // If no specific IDs given, could query top N hottest crowds
            Object topN = request.get("top_n");
            log.info("Cache warmup requested without specific crowdIds, top_n={}", topN);
            return ApiResponse.ok("No crowd IDs provided for warmup");
        }

        crowdCacheService.warmupCaches(crowdIds);
        log.info("Cache warmup triggered for {} crowd IDs", crowdIds.size());
        return ApiResponse.ok("Warmup initiated for " + crowdIds.size() + " crowds");
    }

    /**
     * List crowd packets with pagination.
     */
    @GetMapping("/list")
    public ApiResponse<PageResult<CrowdMeta>> listCrowds(
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size) {
        log.debug("List crowds: page={}, size={}", page, size);
        int offset = (page - 1) * size;
        long total = crowdMetaMapper.countCrowdMetaTotal();
        if (total == 0) {
            return ApiResponse.ok(PageResult.empty());
        }
        List<CrowdMeta> list = crowdMetaMapper.selectCrowdMetaList(offset, size);
        crowdMetrics.setCrowdCount(total);   // 更新 crowd_total_count gauge（面板用）
        crowdMetrics.setActiveUsers(total); // crowd_active_users 近似（人群包数据按用户维度近似活跃数）
        return ApiResponse.ok(PageResult.of(total, list));
    }

    /**
     * Search crowd packets by keyword for autocomplete suggestions.
     */
    @GetMapping("/suggestions")
    public ApiResponse<List<CrowdMeta>> getCrowdSuggestions(
            @RequestParam String keyword) {
        log.debug("Get crowd suggestions: keyword={}", keyword);
        if (keyword == null || keyword.trim().isEmpty()) {
            return ApiResponse.ok(List.of());
        }
        List<CrowdMeta> suggestions = crowdMetaMapper.selectCrowdSuggestions(keyword.trim(), 10);
        return ApiResponse.ok(suggestions);
    }
}
