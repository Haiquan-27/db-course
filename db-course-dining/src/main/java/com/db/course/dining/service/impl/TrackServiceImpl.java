package com.db.course.dining.service.impl;

import com.db.course.common.dto.TrackEventRequest;
import com.db.course.common.entity.SnowflakeIdGenerator;
import com.db.course.common.entity.TrackEvent;
import com.db.course.common.utils.JsonUtils;
import com.db.course.dining.monitor.TrackMetrics;
import com.db.course.dining.service.TrackService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Track service implementation.
 *
 * Design: 埋点接口只负责写日志文件，后续由 Flume 采集到 Kafka。
 * MySQL 写入、Redis 计数等均由 Flink/Spark 管道完成。
 *
 * Flow: HTTP → generate ID → log to file → return ID
 *       (Flume spooldir → Kafka → Flink → HDFS/MySQL/HBase)
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TrackServiceImpl implements TrackService {

    private static final Logger TRACK_LOGGER = LoggerFactory.getLogger("TRACK_LOGGER");

    private final SnowflakeIdGenerator snowflakeIdGenerator;
    private final TrackMetrics trackMetrics;

    @Override
    public String receiveEvent(TrackEventRequest request) {
        String eventId = snowflakeIdGenerator.nextIdStr("e_");
        logEvent(request, eventId);
        trackMetrics.incrementTrackEvent(request.getEventType());
        return eventId;
    }

    @Override
    public List<String> receiveBatch(List<TrackEventRequest> requests) {
        List<String> ids = new ArrayList<>(requests.size());
        for (TrackEventRequest request : requests) {
            String eventId = snowflakeIdGenerator.nextIdStr("e_");
            ids.add(eventId);
            logEvent(request, eventId);
            trackMetrics.incrementTrackEvent(request.getEventType());
        }
        return ids;
    }

    @Override
    public String getOrCreateDeviceId() {
        return snowflakeIdGenerator.nextIdStr("d_");
    }

    /**
     * Serialize event to JSON and write to TRACK_LOGGER.
     * Logback routes TRACK_LOGGER → /var/log/db-course/track/events.log
     * Flume spooldir source picks up this file → Kafka → Flink pipeline.
     */
    private void logEvent(TrackEventRequest request, String eventId) {
        LocalDateTime now = request.getEventTime() != null ? request.getEventTime() : LocalDateTime.now();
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
                .ip(request.getIp())
                .userAgent(request.getUserAgent())
                .sessionId(request.getSessionId())
                .referrer(request.getReferrer())
                .utmSource(request.getUtmSource())
                .utmMedium(request.getUtmMedium())
                .utmCampaign(request.getUtmCampaign())
                .build();

        String jsonLog = JsonUtils.toJson(event);
        if (jsonLog != null) {
            TRACK_LOGGER.info(jsonLog);
        }
    }
}
