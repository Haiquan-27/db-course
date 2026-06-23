package com.db.course.dining.service.impl;

import com.db.course.dining.mapper.TrackEventMapper;
import com.db.course.dining.service.HeatmapService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Heatmap service implementation with Redis caching.
 *
 * Aggregates click coordinate data from t_track_event.extra_data JSON,
 * normalizes to viewport percentage grid, and caches results in Redis.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HeatmapServiceImpl implements HeatmapService {

    private final TrackEventMapper trackEventMapper;
    private final StringRedisTemplate redisTemplate;

    private static final String HEATMAP_CACHE_PREFIX = "heatmap:";
    private static final String OVERVIEW_CACHE_PREFIX = "track:overview:";
    private static final String PAGE_STATS_CACHE_PREFIX = "track:pages:";
    private static final long CACHE_TTL_MINUTES = 5;

    // Grid resolution: divide viewport into GRID_SIZE x GRID_SIZE cells
    private static final int GRID_SIZE = 20;

    @Override
    public Map<String, Object> getHeatmapData(String pageUrl, String startDate, String endDate) {
        String cacheKey = HEATMAP_CACHE_PREFIX + (pageUrl != null ? pageUrl.hashCode() : "all") + ":" + startDate + ":" + endDate;
        String cached = redisTemplate.opsForValue().get(cacheKey);
        if (cached != null) {
            try {
                return com.db.course.common.utils.JsonUtils.fromJson(cached, Map.class);
            } catch (Exception e) {
                log.warn("Failed to parse cached heatmap data, regenerating", e);
            }
        }

        List<Map<String, Object>> clickEvents = trackEventMapper.selectClickEventsForHeatmap(pageUrl, startDate, endDate);

        // Build heatmap grid: grid[y][x] = click count
        int[][] grid = new int[GRID_SIZE][GRID_SIZE];
        List<Map<String, Object>> points = new ArrayList<>();

        for (Map<String, Object> event : clickEvents) {
            try {
                Object clickXObj = event.get("click_x");
                Object clickYObj = event.get("click_y");
                Object vpWidthObj = event.get("viewport_width");
                Object vpHeightObj = event.get("viewport_height");

                if (clickXObj == null || clickYObj == null || vpWidthObj == null || vpHeightObj == null) {
                    continue;
                }

                double clickX = Double.parseDouble(clickXObj.toString());
                double clickY = Double.parseDouble(clickYObj.toString());
                double vpWidth = Double.parseDouble(vpWidthObj.toString());
                double vpHeight = Double.parseDouble(vpHeightObj.toString());

                if (vpWidth <= 0 || vpHeight <= 0) continue;

                // Normalize to percentage
                double pctX = (clickX / vpWidth) * 100.0;
                double pctY = (clickY / vpHeight) * 100.0;

                // Clamp to 0-99.9
                pctX = Math.min(Math.max(pctX, 0), 99.9);
                pctY = Math.min(Math.max(pctY, 0), 99.9);

                // Map to grid cell
                int gridX = (int) (pctX / (100.0 / GRID_SIZE));
                int gridY = (int) (pctY / (100.0 / GRID_SIZE));
                gridX = Math.min(gridX, GRID_SIZE - 1);
                gridY = Math.min(gridY, GRID_SIZE - 1);

                grid[gridY][gridX]++;

                // Also add individual point for detailed view
                Map<String, Object> point = new LinkedHashMap<>();
                point.put("x", Math.round(pctX * 10.0) / 10.0);
                point.put("y", Math.round(pctY * 10.0) / 10.0);
                point.put("element_id", event.get("element_id"));
                point.put("element_xpath", event.get("element_xpath"));
                point.put("scroll_y", event.get("scroll_y"));
                points.add(point);
            } catch (NumberFormatException e) {
                // Skip events with invalid coordinate data
            }
        }

        // Convert grid to list format for ECharts heatmap
        List<Map<String, Object>> gridData = new ArrayList<>();
        int maxCount = 0;
        for (int y = 0; y < GRID_SIZE; y++) {
            for (int x = 0; x < GRID_SIZE; x++) {
                if (grid[y][x] > 0) {
                    Map<String, Object> cell = new LinkedHashMap<>();
                    cell.put("x", x);
                    cell.put("y", y);
                    cell.put("value", grid[y][x]);
                    gridData.add(cell);
                    maxCount = Math.max(maxCount, grid[y][x]);
                }
            }
        }

        // Element ranking by click count
        Map<String, Integer> elementCounts = new HashMap<>();
        for (Map<String, Object> event : clickEvents) {
            String elemId = event.get("element_id") != null ? event.get("element_id").toString() : "";
            String elemXpath = event.get("element_xpath") != null ? event.get("element_xpath").toString() : "";
            String key = !elemId.isEmpty() ? elemId : (!elemXpath.isEmpty() ? elemXpath : "unknown");
            elementCounts.merge(key, 1, Integer::sum);
        }
        List<Map<String, Object>> elementRanking = elementCounts.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                .limit(20)
                .map(e -> {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("element", e.getKey());
                    item.put("clicks", e.getValue());
                    return item;
                })
                .toList();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("total_clicks", clickEvents.size());
        result.put("grid_size", GRID_SIZE);
        result.put("grid", gridData);
        result.put("max_count", maxCount);
        result.put("points", points);
        result.put("element_ranking", elementRanking);
        result.put("page_url", pageUrl);
        result.put("start_date", startDate);
        result.put("end_date", endDate);

        // Cache result
        try {
            String json = com.db.course.common.utils.JsonUtils.toJson(result);
            if (json != null) {
                redisTemplate.opsForValue().set(cacheKey, json, CACHE_TTL_MINUTES, TimeUnit.MINUTES);
            }
        } catch (Exception e) {
            log.warn("Failed to cache heatmap data", e);
        }

        return result;
    }

    @Override
    public Map<String, Object> getOverviewStats(String startDate, String endDate) {
        String cacheKey = OVERVIEW_CACHE_PREFIX + startDate + ":" + endDate;
        String cached = redisTemplate.opsForValue().get(cacheKey);
        if (cached != null) {
            try {
                return com.db.course.common.utils.JsonUtils.fromJson(cached, Map.class);
            } catch (Exception e) {
                log.warn("Failed to parse cached overview stats", e);
            }
        }

        List<Map<String, Object>> rows = trackEventMapper.selectOverviewStats(startDate, endDate);

        long totalEvents = 0;
        long totalPv = 0;
        long totalClicks = 0;
        long totalSearches = 0;
        long uniqueDevices = 0;
        long avgDurationMs = 0;
        long durationCount = 0;

        // Aggregate from per-event-type rows
        Map<String, Object> byType = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            String eventType = row.get("event_type") != null ? row.get("event_type").toString() : "unknown";
            long count = ((Number) row.get("event_count")).longValue();
            long devices = ((Number) row.get("unique_devices")).longValue();
            Object avgDur = row.get("avg_duration_ms");

            Map<String, Object> typeStat = new LinkedHashMap<>();
            typeStat.put("count", count);
            typeStat.put("unique_devices", devices);
            typeStat.put("avg_duration_ms", avgDur);
            byType.put(eventType, typeStat);

            totalEvents += count;
            if ("page_view".equals(eventType)) {
                totalPv = count;
                if (avgDur != null) {
                    avgDurationMs += ((Number) avgDur).longValue();
                    durationCount++;
                }
            } else if ("click".equals(eventType)) {
                totalClicks = count;
            } else if ("search".equals(eventType)) {
                totalSearches = count;
            }
        }

        // Get overall unique devices
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("total_events", totalEvents);
        result.put("page_views", totalPv);
        result.put("clicks", totalClicks);
        result.put("searches", totalSearches);
        result.put("avg_duration_ms", durationCount > 0 ? avgDurationMs / durationCount : 0);
        result.put("by_type", byType);
        result.put("start_date", startDate);
        result.put("end_date", endDate);

        try {
            String json = com.db.course.common.utils.JsonUtils.toJson(result);
            if (json != null) {
                redisTemplate.opsForValue().set(cacheKey, json, CACHE_TTL_MINUTES, TimeUnit.MINUTES);
            }
        } catch (Exception e) {
            log.warn("Failed to cache overview stats", e);
        }

        return result;
    }

    @Override
    public List<Map<String, Object>> getPageStats(String startDate, String endDate) {
        String cacheKey = PAGE_STATS_CACHE_PREFIX + startDate + ":" + endDate;
        String cached = redisTemplate.opsForValue().get(cacheKey);
        if (cached != null) {
            try {
                return com.db.course.common.utils.JsonUtils.fromJson(cached, List.class);
            } catch (Exception e) {
                log.warn("Failed to parse cached page stats", e);
            }
        }

        List<Map<String, Object>> result = trackEventMapper.selectPageStats(startDate, endDate);

        try {
            String json = com.db.course.common.utils.JsonUtils.toJson(result);
            if (json != null) {
                redisTemplate.opsForValue().set(cacheKey, json, CACHE_TTL_MINUTES, TimeUnit.MINUTES);
            }
        } catch (Exception e) {
            log.warn("Failed to cache page stats", e);
        }

        return result;
    }

    @Override
    public List<String> getPageUrls(String startDate, String endDate) {
        return trackEventMapper.selectDistinctPageUrls(startDate, endDate);
    }
}
