package com.db.course.crowd.mapper;

import com.db.course.common.dto.EventTrendVO;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;
import java.util.Map;

@Mapper
public interface EventStatsMapper {

    List<Map<String, Object>> selectTodayEventCounts();

    List<EventTrendVO> selectHourlyEventTrend();

    long selectActiveDeviceCount();

    long selectOnlineDeviceCount(@Param("minutesAgo") int minutesAgo);
}
