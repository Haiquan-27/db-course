package com.db.course.dining.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;
import java.util.Map;

/**
 * MyBatis mapper for pre-aggregated heatmap and stats tables
 * (t_heatmap_grid, t_heatmap_element, t_track_stats_daily).
 * These tables are written by Flink, read by the dining API.
 */
@Mapper
public interface HeatmapMapper {

    /**
     * Query aggregated heatmap grid data from t_heatmap_grid.
     * Returns grid_x, grid_y, SUM(click_count) grouped by grid position.
     */
    List<Map<String, Object>> selectHeatmapGrid(
            @Param("pageUrl") String pageUrl,
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    /**
     * Query element click ranking from t_heatmap_element.
     * Returns element_id, element_xpath, SUM(click_count) grouped by element.
     */
    List<Map<String, Object>> selectElementRanking(
            @Param("pageUrl") String pageUrl,
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    /**
     * Query page-level stats from t_track_stats_daily.
     * Aggregates across dates: total events, PV, clicks, searches, UV, avg duration.
     */
    List<Map<String, Object>> selectPageStatsDaily(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    /**
     * Query overview stats from t_track_stats_daily.
     * Aggregates by event_type across all pages and dates.
     */
    List<Map<String, Object>> selectOverviewStatsDaily(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    /**
     * Get distinct page URLs that have click events.
     */
    @Select("SELECT DISTINCT page_url FROM t_track_stats_daily " +
            "WHERE event_type = 'click' AND page_url IS NOT NULL " +
            "AND dt >= #{startDate} AND dt < #{endDate} " +
            "ORDER BY page_url LIMIT 200")
    List<String> selectDistinctPageUrls(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);
}
