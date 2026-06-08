package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.functions.MapFunction;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Maps a TrackEvent to a TrackEventCounter by extracting eventType,
 * date/hour from eventTime, and deviceId.
 */
public class TrackEventToCounterMapper implements MapFunction<TrackEvent, TrackEventCounter> {

    private static final long serialVersionUID = 1L;

    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final DateTimeFormatter HOUR_FORMATTER = DateTimeFormatter.ofPattern("HH");

    @Override
    public TrackEventCounter map(TrackEvent event) {
        if (event == null) {
            return null;
        }

        LocalDateTime eventTime = event.getEventTime();
        String dt = eventTime != null ? eventTime.format(DT_FORMATTER) : "unknown";
        String hour = eventTime != null ? eventTime.format(HOUR_FORMATTER) : "00";

        return TrackEventCounter.builder()
                .eventType(event.getEventType())
                .dt(dt)
                .hour(hour)
                .deviceId(event.getDeviceId())
                .build();
    }
}
