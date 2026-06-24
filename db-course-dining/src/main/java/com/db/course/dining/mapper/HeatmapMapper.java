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
 *
 * Fallback methods query t_track_event directly when pre-aggregated tables are empty.
 */
@Mapper
public interface HeatmapMapper {

    List<Map<String, Object>> selectHeatmapGrid(
            @Param("pageUrl") String pageUrl,
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    List<Map<String, Object>> selectElementRanking(
            @Param("pageUrl") String pageUrl,
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    List<Map<String, Object>> selectPageStatsDaily(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    List<Map<String, Object>> selectOverviewStatsDaily(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    @Select("SELECT DISTINCT page_url FROM t_track_stats_daily " +
            "WHERE event_type = 'click' AND page_url IS NOT NULL " +
            "AND dt >= #{startDate} AND dt < #{endDate} " +
            "ORDER BY page_url LIMIT 200")
    List<String> selectDistinctPageUrls(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    // --- Fallback methods querying t_track_event directly ---

    @Select("SELECT DISTINCT page_url FROM t_track_event " +
            "WHERE event_type = 'click' AND page_url IS NOT NULL " +
            "AND event_time >= #{startDate} AND event_time < #{endDate} " +
            "ORDER BY page_url LIMIT 200")
    List<String> selectDistinctPageUrlsFromEvents(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    List<Map<String, Object>> selectPageStatsFromEvents(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    List<Map<String, Object>> selectOverviewStatsFromEvents(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    List<Map<String, Object>> selectElementRankingFromEvents(
            @Param("pageUrl") String pageUrl,
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);
}
