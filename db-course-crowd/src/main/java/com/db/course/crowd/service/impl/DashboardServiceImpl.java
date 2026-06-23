package com.db.course.crowd.service.impl;

import com.db.course.common.dto.DashboardStatsVO;
import com.db.course.common.dto.EventTrendVO;
import com.db.course.common.dto.StorageBenchmarkVO;
import com.db.course.common.entity.BenchmarkHistory;
import com.db.course.common.entity.CrowdMeta;
import com.db.course.crowd.mapper.BenchmarkHistoryMapper;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.mapper.EventStatsMapper;
import com.db.course.crowd.service.DashboardService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class DashboardServiceImpl implements DashboardService {

    private final EventStatsMapper eventStatsMapper;
    private final CrowdMetaMapper crowdMetaMapper;
    private final BenchmarkHistoryMapper benchmarkHistoryMapper;

    @Override
    public DashboardStatsVO getStats() {
        long todayEvents = 0;
        long activeDevices = 0;
        long onlineDevices = 0;

        try {
            List<Map<String, Object>> counts = eventStatsMapper.selectTodayEventCounts();
            for (Map<String, Object> row : counts) {
                long cnt = ((Number) row.get("cnt")).longValue();
                todayEvents += cnt;
            }
        } catch (Exception e) {
            log.warn("Failed to query today event counts: {}", e.getMessage());
        }

        try {
            activeDevices = eventStatsMapper.selectActiveDeviceCount();
        } catch (Exception e) {
            log.warn("Failed to query active device count: {}", e.getMessage());
        }

        try {
            onlineDevices = eventStatsMapper.selectOnlineDeviceCount(5);
        } catch (Exception e) {
            log.warn("Failed to query online device count: {}", e.getMessage());
        }

        long crowdCount = crowdMetaMapper.countCrowdMetaTotal();

        return DashboardStatsVO.builder()
                .todayEvents(todayEvents)
                .activeDevices(activeDevices)
                .onlineDevices(onlineDevices)
                .crowdCount(crowdCount)
                .build();
    }

    @Override
    public List<EventTrendVO> getEventTrend() {
        List<EventTrendVO> trend;
        try {
            trend = eventStatsMapper.selectHourlyEventTrend();
        } catch (Exception e) {
            log.warn("Failed to query event trend: {}", e.getMessage());
            trend = Collections.emptyList();
        }

        // Fill missing hours with zeros
        Map<String, EventTrendVO> trendMap = trend.stream()
                .collect(Collectors.toMap(EventTrendVO::getHour, t -> t));

        List<EventTrendVO> result = new ArrayList<>();
        for (int h = 0; h < 24; h++) {
            String hour = String.format("%02d:00", h);
            EventTrendVO vo = trendMap.get(hour);
            if (vo != null) {
                result.add(vo);
            } else {
                result.add(EventTrendVO.builder()
                        .hour(hour)
                        .pageView(0)
                        .click(0)
                        .search(0)
                        .order(0)
                        .build());
            }
        }
        return result;
    }

    @Override
    public List<CrowdMeta> getTopCrowds() {
        return crowdMetaMapper.selectTopCrowds(10);
    }

    @Override
    public List<StorageBenchmarkVO> getStorageBenchmark() {
        List<BenchmarkHistory> recent;
        try {
            recent = benchmarkHistoryMapper.selectRecent(100);
        } catch (Exception e) {
            log.warn("Failed to query benchmark history: {}", e.getMessage());
            return Collections.emptyList();
        }

        // Average latency per backend from recent runs
        Map<String, List<Long>> byBackend = new LinkedHashMap<>();
        for (BenchmarkHistory h : recent) {
            if (h.getBackend() != null && h.getLatencyMs() != null && h.getLatencyMs() > 0) {
                byBackend.computeIfAbsent(h.getBackend(), k -> new ArrayList<>())
                        .add(h.getLatencyMs());
            }
        }

        List<StorageBenchmarkVO> result = new ArrayList<>();
        for (Map.Entry<String, List<Long>> entry : byBackend.entrySet()) {
            long avg = (long) entry.getValue().stream()
                    .mapToLong(Long::longValue)
                    .average()
                    .orElse(0);
            result.add(StorageBenchmarkVO.builder()
                    .backend(entry.getKey())
                    .latencyMs(avg)
                    .build());
        }
        return result;
    }
}
