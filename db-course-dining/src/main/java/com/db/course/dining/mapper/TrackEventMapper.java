package com.db.course.dining.mapper;

import com.db.course.common.entity.TrackEvent;
import org.apache.ibatis.annotations.*;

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
}
