package com.db.course.dining.service;

import java.util.List;
import java.util.Map;

/**
 * Service for heatmap and track event analytics queries.
 */
public interface HeatmapService {

    /**
     * Get aggregated heatmap data for a page URL within a date range.
     * Returns a grid of click counts normalized by viewport percentage.
     *
     * @param pageUrl   the page URL to query (optional, if null returns all pages)
     * @param startDate start date in yyyy-MM-dd format
     * @param endDate   end date in yyyy-MM-dd format (exclusive)
     * @return heatmap data with grid coordinates and click counts
     */
    Map<String, Object> getHeatmapData(String pageUrl, String startDate, String endDate);

    /**
     * Get overview statistics for a date range.
     *
     * @param startDate start date in yyyy-MM-dd format
     * @param endDate   end date in yyyy-MM-dd format (exclusive)
     * @return overview stats: total events, PV, UV, clicks, avg duration by event type
     */
    Map<String, Object> getOverviewStats(String startDate, String endDate);

    /**
     * Get page-level statistics ranked by total events.
     *
     * @param startDate start date in yyyy-MM-dd format
     * @param endDate   end date in yyyy-MM-dd format (exclusive)
     * @return list of page stats
     */
    List<Map<String, Object>> getPageStats(String startDate, String endDate);

    /**
     * Get distinct page URLs that have click events.
     *
     * @param startDate start date in yyyy-MM-dd format
     * @param endDate   end date in yyyy-MM-dd format (exclusive)
     * @return list of page URLs
     */
    List<String> getPageUrls(String startDate, String endDate);
}
