package com.db.course.crowd.service;

import com.db.course.common.dto.DashboardStatsVO;
import com.db.course.common.dto.EventTrendVO;
import com.db.course.common.dto.StorageBenchmarkVO;
import com.db.course.common.entity.CrowdMeta;

import java.util.List;

public interface DashboardService {

    DashboardStatsVO getStats();

    List<EventTrendVO> getEventTrend();

    List<CrowdMeta> getTopCrowds();

    List<StorageBenchmarkVO> getStorageBenchmark();
}
