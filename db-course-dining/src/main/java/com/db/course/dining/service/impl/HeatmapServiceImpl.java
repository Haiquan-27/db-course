package com.db.course.dining.service.impl;

import com.db.course.dining.mapper.HeatmapMapper;
import com.db.course.dining.service.HeatmapService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Heatmap service implementation with fallback from pre-aggregated tables to raw events.
 *
 * Primary: queries pre-aggregated tables (t_heatmap_grid, t_heatmap_element, t_track_stats_daily)
 * populated by Flink pipeline.
 * Fallback: when pre-aggregated tables return no data, queries t_track_event directly.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HeatmapServiceImpl implements HeatmapService {

    private final HeatmapMapper heatmapMapper;
    private final StringRedisTemplate redisTemplate;

    private static final String HEATMAP_CACHE_PREFIX = "heatmap:";
    private static final String OVERVIEW_CACHE_PREFIX = "track:overview:";
    private static final String PAGE_STATS_CACHE_PREFIX = "track:pages:";
    private static final long CACHE_TTL_MINUTES = 5;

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

        // Query pre-aggregated grid data
        List<Map<String, Object>> gridRows = heatmapMapper.selectHeatmapGrid(pageUrl, startDate, endDate);
        List<Map<String, Object>> elementRows = heatmapMapper.selectElementRanking(pageUrl, startDate, endDate);

        // Fallback to raw events when pre-aggregated tables are empty
        if (gridRows.isEmpty() && elementRows.isEmpty()) {
            log.info("Pre-aggregated tables empty, falling back to t_track_event for heatmap data");
            elementRows = heatmapMapper.selectElementRankingFromEvents(pageUrl, startDate, endDate);
        }

        // Build grid data for ECharts
        List<Map<String, Object>> gridData = new ArrayList<>();
        int maxCount = 0;
        int totalClicks = 0;
        for (Map<String, Object> row : gridRows) {
            Map<String, Object> cell = new LinkedHashMap<>();
            int gridX = ((Number) row.get("grid_x")).intValue();
            int gridY = ((Number) row.get("grid_y")).intValue();
            int clickCount = ((Number) row.get("click_count")).intValue();
            cell.put("x", gridX);
            cell.put("y", gridY);
            cell.put("value", clickCount);
            gridData.add(cell);
            maxCount = Math.max(maxCount, clickCount);
            totalClicks += clickCount;
        }

        // Build element ranking
        List<Map<String, Object>> elementRanking = new ArrayList<>();
        for (Map<String, Object> row : elementRows) {
            Map<String, Object> item = new LinkedHashMap<>();
            String elemId = row.get("element_id") != null ? row.get("element_id").toString() : "";
            String elemXpath = row.get("element_xpath") != null ? row.get("element_xpath").toString() : "";
            String key = !elemId.isEmpty() ? elemId : (!elemXpath.isEmpty() ? elemXpath : "unknown");
            item.put("element", key);
            item.put("clicks", ((Number) row.get("click_count")).intValue());
            elementRanking.add(item);
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("total_clicks", totalClicks);
        result.put("grid_size", 20);
        result.put("grid", gridData);
        result.put("max_count", maxCount);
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

        List<Map<String, Object>> rows = heatmapMapper.selectOverviewStatsDaily(startDate, endDate);

        // Fallback to raw events
        if (rows.isEmpty()) {
            log.info("Pre-aggregated tables empty, falling back to t_track_event for overview stats");
            rows = heatmapMapper.selectOverviewStatsFromEvents(startDate, endDate);
        }

        long totalEvents = 0;
        long totalPv = 0;
        long totalClicks = 0;
        long totalSearches = 0;
        long avgDurationMs = 0;
        long durationCount = 0;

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

        List<Map<String, Object>> result = heatmapMapper.selectPageStatsDaily(startDate, endDate);

        // Fallback to raw events
        if (result.isEmpty()) {
            log.info("Pre-aggregated tables empty, falling back to t_track_event for page stats");
            result = heatmapMapper.selectPageStatsFromEvents(startDate, endDate);
        }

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
        List<String> urls = heatmapMapper.selectDistinctPageUrls(startDate, endDate);

        // Fallback to raw events
        if (urls.isEmpty()) {
            log.info("Pre-aggregated tables empty, falling back to t_track_event for page URLs");
            urls = heatmapMapper.selectDistinctPageUrlsFromEvents(startDate, endDate);
        }

        return urls;
    }
}
