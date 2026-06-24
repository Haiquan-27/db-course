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

    @Insert("INSERT INTO t_track_event (event_id, device_id, user_id, session_id, event_type, page_url, "
            + "element_id, restaurant_id, duration_ms, city, district, device_type, os_type, "
            + "extra_data, event_time, ip, user_agent, referrer, utm_source, utm_medium, utm_campaign) "
            + "VALUES (#{eventId}, #{deviceId}, #{userId}, #{sessionId}, #{eventType}, #{pageUrl}, "
            + "#{elementId}, #{restaurantId}, #{durationMs}, #{city}, #{district}, "
            + "#{deviceType}, #{osType}, #{extraData}, #{eventTime}, #{ip}, #{userAgent}, "
            + "#{referrer}, #{utmSource}, #{utmMedium}, #{utmCampaign})")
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

}
