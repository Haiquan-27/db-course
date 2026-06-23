package com.db.course.dining.mapper;

import com.db.course.common.entity.TrackEvent;
import org.apache.ibatis.annotations.*;

import java.util.List;
import java.util.Map;

/**
 * MyBatis mapper for t_track_event table.
 */
@Mapper
public interface TrackEventMapper {

    @Insert("INSERT INTO t_track_event (event_id, device_id, user_id, event_type, page_url, "
            + "element_id, restaurant_id, duration_ms, city, district, device_type, os_type, "
            + "extra_data, event_time) "
            + "VALUES (#{eventId}, #{deviceId}, #{userId}, #{eventType}, #{pageUrl}, "
            + "#{elementId}, #{restaurantId}, #{durationMs}, #{city}, #{district}, "
            + "#{deviceType}, #{osType}, #{extraData}, #{eventTime})")
    int insert(TrackEvent trackEvent);

    @Select("SELECT COUNT(*) FROM t_track_event WHERE device_id = #{deviceId}")
    int countByDeviceId(@Param("deviceId") String deviceId);

    @Select("SELECT t.restaurant_id, r.name AS restaurant_name, t.event_time "
            + "FROM t_track_event t "
            + "LEFT JOIN t_restaurant r ON t.restaurant_id = r.restaurant_id "
            + "WHERE t.user_id = #{userId} AND t.restaurant_id IS NOT NULL "
            + "ORDER BY t.event_time DESC LIMIT #{limit}")
    List<Map<String, Object>> selectRecentViewsByUserId(@Param("userId") String userId, @Param("limit") int limit);

    @Select("SELECT DISTINCT JSON_UNQUOTE(JSON_EXTRACT(extra_data, '$.keyword')) AS keyword "
            + "FROM t_track_event "
            + "WHERE user_id = #{userId} AND event_type = 'search' "
            + "  AND extra_data IS NOT NULL AND JSON_VALID(extra_data) "
            + "  AND JSON_UNQUOTE(JSON_EXTRACT(extra_data, '$.keyword')) IS NOT NULL "
            + "ORDER BY event_time DESC LIMIT #{limit}")
    List<String> selectRecentSearchKeywordsByUserId(@Param("userId") String userId, @Param("limit") int limit);

    // ========== Heatmap & Stats Queries ==========

    /**
     * Query click events with coordinate data from extra_data for heatmap.
     */
    List<Map<String, Object>> selectClickEventsForHeatmap(
            @Param("pageUrl") String pageUrl,
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    /**
     * Get distinct page URLs that have click events (for page selector).
     */
    @Select("SELECT DISTINCT page_url FROM t_track_event "
            + "WHERE event_type = 'click' AND page_url IS NOT NULL "
            + "AND event_time >= #{startDate} AND event_time < #{endDate} "
            + "ORDER BY page_url LIMIT 200")
    List<String> selectDistinctPageUrls(@Param("startDate") String startDate, @Param("endDate") String endDate);

    /**
     * Aggregate stats by page URL.
     */
    List<Map<String, Object>> selectPageStats(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);

    /**
     * Overview stats for a date range.
     */
    List<Map<String, Object>> selectOverviewStats(
            @Param("startDate") String startDate,
            @Param("endDate") String endDate);
}
