package com.db.course.flink;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.HashSet;
import java.util.Set;

/**
 * Window function that aggregates TrackStatsRecords within a 5-minute window
 * for a given (dt, pageUrl, eventType) key.
 *
 * Computes: event count, unique device count (approximated via Set in window),
 * and average duration for page_view events.
 */
public class StatsWindowFunction extends ProcessWindowFunction<
        TrackStatsRecord, StatsWindowResult, String, TimeWindow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void process(String key,
                        Context ctx,
                        Iterable<TrackStatsRecord> records,
                        Collector<StatsWindowResult> out) {
        long eventCount = 0;
        Set<String> deviceSet = new HashSet<>();
        long totalDuration = 0;
        int durationCount = 0;

        for (TrackStatsRecord record : records) {
            eventCount++;
            if (record.getDeviceId() != null && !record.getDeviceId().isEmpty()) {
                deviceSet.add(record.getDeviceId());
            }
            if (record.getDurationMs() > 0) {
                totalDuration += record.getDurationMs();
                durationCount++;
            }
        }

        // Parse key. Two shapes share this function:
        //   daily : "dt|pageUrl|eventType"            (3 parts)
        //   hourly: "dt|hour|pageUrl|eventType"       (4 parts)
        // pageUrl 一定以 "/" 开头（或 "unknown"），所以 parts.length 可以安全区分两种形状。
        String[] parts = key.split("\\|", 4);
        String dt;
        int hour = -1;
        String pageUrl;
        String eventType;
        if (parts.length >= 4) {
            dt = parts[0];
            try {
                hour = Integer.parseInt(parts[1]);
            } catch (NumberFormatException e) {
                hour = 0;
            }
            pageUrl = parts[2];
            eventType = parts[3];
        } else {
            dt = parts.length > 0 ? parts[0] : "unknown";
            pageUrl = parts.length > 1 ? parts[1] : "unknown";
            eventType = parts.length > 2 ? parts[2] : "unknown";
        }

        int avgDurationMs = durationCount > 0 ? (int) (totalDuration / durationCount) : 0;

        out.collect(StatsWindowResult.builder()
                .dt(dt)
                .hour(hour)
                .pageUrl(pageUrl)
                .eventType(eventType)
                .eventCount(eventCount)
                .uniqueDevices(deviceSet.size())
                .avgDurationMs(avgDurationMs)
                .build());
    }
}
