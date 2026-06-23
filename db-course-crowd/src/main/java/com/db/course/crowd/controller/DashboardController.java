package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.DashboardStatsVO;
import com.db.course.common.dto.EventTrendVO;
import com.db.course.common.dto.StorageBenchmarkVO;
import com.db.course.common.entity.CrowdMeta;
import com.db.course.crowd.service.DashboardService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@Slf4j
@RestController
@RequestMapping("/api/dashboard")
@RequiredArgsConstructor
public class DashboardController {

    private final DashboardService dashboardService;

    @GetMapping("/stats")
    public ApiResponse<DashboardStatsVO> getStats() {
        return ApiResponse.ok(dashboardService.getStats());
    }

    @GetMapping("/event-trend")
    public ApiResponse<List<EventTrendVO>> getEventTrend() {
        return ApiResponse.ok(dashboardService.getEventTrend());
    }

    @GetMapping("/top-crowds")
    public ApiResponse<List<CrowdMeta>> getTopCrowds() {
        return ApiResponse.ok(dashboardService.getTopCrowds());
    }

    @GetMapping("/storage-benchmark")
    public ApiResponse<List<StorageBenchmarkVO>> getStorageBenchmark() {
        return ApiResponse.ok(dashboardService.getStorageBenchmark());
    }
}
