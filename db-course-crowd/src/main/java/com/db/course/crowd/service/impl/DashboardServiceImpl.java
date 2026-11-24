package com.db.course.crowd.service.impl;

import com.db.course.common.dto.DashboardStatsVO;
import com.db.course.common.dto.EventTrendVO;
import com.db.course.common.entity.CrowdMeta;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.mapper.EventStatsMapper;
import com.db.course.crowd.service.DashboardService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class DashboardServiceImpl implements DashboardService {

    private final EventStatsMapper eventStatsMapper;
    private final CrowdMetaMapper crowdMetaMapper;
    private final StringRedisTemplate redisTemplate;

    /** Flink RedisCounterSink 写的小时级在线设备 HyperLogLog 键前缀（track:online:<yyyyMMddHH>）。 */
    private static final String ONLINE_HLL_PREFIX = "track:online:";
    private static final DateTimeFormatter HOUR_KEY_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMddHH");

    /**
     * 本小时在线设备数：直接 PFCOUNT Flink 实时写进 Redis 的 HyperLogLog。
     * 与「活跃设备」（今日去重设备数，按天累计）语义不同 —— 这个是最近一小时内的去重设备。
     * 拿不到（Redis 没数据/连不上）时返回 null，由调用方回退到库里的小时表口径。
     */
    private Long currentHourOnlineDevices() {
        try {
            String key = ONLINE_HLL_PREFIX + LocalDateTime.now().format(HOUR_KEY_FORMATTER);
            Long n = redisTemplate.execute(
                    (RedisCallback<Long>) con -> con.pfCount(key.getBytes(StandardCharsets.UTF_8)));
            return (n != null && n > 0) ? n : null;
        } catch (Exception e) {
            log.warn("Failed to PFCOUNT online devices from Redis: {}", e.getMessage());
            return null;
        }
    }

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

        Long online = currentHourOnlineDevices();
        if (online != null) {
            onlineDevices = online;
        } else {
            try {
                onlineDevices = eventStatsMapper.selectOnlineDeviceCount(5);
            } catch (Exception e) {
                log.warn("Failed to query online device count: {}", e.getMessage());
            }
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
}
