package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Flink FlatMapFunction that extracts stats dimensions from every TrackEvent.
 * Emits one TrackStatsRecord per event for downstream windowed aggregation.
 */
public class TrackStatsAggregator implements FlatMapFunction<TrackEvent, TrackStatsRecord> {

    private static final long serialVersionUID = 1L;
    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd");

    @Override
    public void flatMap(TrackEvent event, Collector<TrackStatsRecord> out) {
        if (event == null || event.getEventType() == null) {
            return;
        }

        String dt = event.getEventTime() != null ? event.getEventTime().format(DT_FORMATTER) : "unknown";
        String pageUrl = event.getPageUrl() != null ? event.getPageUrl() : "unknown";
        String deviceId = event.getDeviceId() != null ? event.getDeviceId() : "";
        int durationMs = event.getDurationMs() != null ? event.getDurationMs() : 0;

        out.collect(TrackStatsRecord.builder()
                .dt(dt)
                .pageUrl(pageUrl)
                .eventType(event.getEventType())
                .deviceId(deviceId)
                .durationMs(durationMs)
                .build());
    }
}
