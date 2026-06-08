package com.db.course.dining.service.impl;

import com.db.course.common.dto.TrackEventRequest;
import com.db.course.common.entity.SnowflakeIdGenerator;
import com.db.course.common.entity.TrackEvent;
import com.db.course.common.utils.JsonUtils;
import com.db.course.dining.mapper.IdMappingMapper;
import com.db.course.dining.mapper.TrackEventMapper;
import com.db.course.dining.monitor.TrackMetrics;
import com.db.course.dining.service.TrackService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Track service implementation.
 *
 * For each event:
 * 1. Generates a snowflake event ID
 * 2. Writes to MySQL t_track_event (baseline comparison)
 * 3. Logs to TRACK_LOGGER as JSON (Flume spooldir source)
 * 4. Updates Redis counters (ZINCRBY) and online set (PFADD)
 *
 * Instrumented with Micrometer for Prometheus metrics export.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TrackServiceImpl implements TrackService {

    private static final Logger TRACK_LOGGER = LoggerFactory.getLogger("TRACK_LOGGER");

    private final TrackEventMapper trackEventMapper;
    private final IdMappingMapper idMappingMapper;
    private final SnowflakeIdGenerator snowflakeIdGenerator;
    private final StringRedisTemplate stringRedisTemplate;
    private final TrackMetrics trackMetrics;

    private static final DateTimeFormatter HOUR_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMddHH");
    private static final DateTimeFormatter DAY_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd");

    @Override
    public String receiveEvent(TrackEventRequest request) {
        long startNano = System.nanoTime();

        // Generate event ID
        String eventId = snowflakeIdGenerator.nextIdStr("e_");
        LocalDateTime now = request.getEventTime() != null ? request.getEventTime() : LocalDateTime.now();

        // Build track event entity
        TrackEvent event = TrackEvent.builder()
                .eventId(eventId)
                .deviceId(request.getDeviceId())
                .userId(request.getUserId())
                .eventType(request.getEventType())
                .pageUrl(request.getPageUrl())
                .elementId(request.getElementId())
                .restaurantId(request.getRestaurantId())
                .durationMs(request.getDurationMs())
                .city(request.getCity())
                .district(request.getDistrict())
                .deviceType(request.getDeviceType())
                .osType(request.getOsType())
                .extraData(request.getExtraData())
                .eventTime(now)
                .build();

        // 1. Write to MySQL (baseline)
        try {
            trackEventMapper.insert(event);
        } catch (Exception e) {
            log.error("Failed to insert track event to MySQL: {}", e.getMessage());
        }

        // 2. Log to TRACK_LOGGER as JSON (Flume will pick this up)
        String jsonLog = JsonUtils.toJson(event);
        if (jsonLog != null) {
            TRACK_LOGGER.info(jsonLog);
        }

        // 3. Update Redis counters
        try {
            updateRedisCounters(event);
        } catch (Exception e) {
            log.error("Failed to update Redis counters: {}", e.getMessage());
        }

        // 4. Record metrics
        trackMetrics.incrementTrackEvent(event.getEventType(), event.getPageUrl());

        // 5. Check ID mapping for first-seen device
        try {
            if (idMappingMapper.selectByDeviceId(request.getDeviceId()) == null) {
                com.db.course.common.entity.IdMapping mapping =
                        new com.db.course.common.entity.IdMapping();
                mapping.setDeviceId(request.getDeviceId());
                mapping.setUserId(request.getUserId());
                mapping.setFirstSeen(now);
                mapping.setLastActiveTime(now);
                idMappingMapper.insert(mapping);
            }
        } catch (Exception e) {
            log.error("Failed to update ID mapping: {}", e.getMessage());
        }

        // Record processing time via Micrometer
        long elapsedMs = (System.nanoTime() - startNano) / 1_000_000L;
        trackMetrics.recordTrackEventProcessing(event.getEventType(), elapsedMs);

        return eventId;
    }

    @Override
    public List<String> receiveBatch(List<TrackEventRequest> requests) {
        List<String> ids = new ArrayList<>(requests.size());
        for (TrackEventRequest request : requests) {
            ids.add(receiveEvent(request));
        }
        return ids;
    }

    @Override
    public String getOrCreateDeviceId() {
        return snowflakeIdGenerator.nextIdStr("d_");
    }

    private void updateRedisCounters(TrackEvent event) {
        LocalDateTime now = event.getEventTime() != null ? event.getEventTime() : LocalDateTime.now();
        String hourKey = now.format(HOUR_FORMATTER);
        String dayKey = now.format(DAY_FORMATTER);

        // ZINCRBY: hourly event counter per type
        String counterKey = "track:counter:" + event.getEventType() + ":" + dayKey;
        stringRedisTemplate.opsForZSet().incrementScore(counterKey, hourKey, 1);
        stringRedisTemplate.expire(counterKey, 7, TimeUnit.DAYS);

        // PFADD: online devices per hour (HyperLogLog)
        String onlineKey = "track:online:" + hourKey;
        stringRedisTemplate.opsForHyperLogLog().add(onlineKey, event.getDeviceId());
        stringRedisTemplate.expire(onlineKey, 1, TimeUnit.DAYS);
    }
}
