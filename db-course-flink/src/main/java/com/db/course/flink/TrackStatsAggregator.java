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
    // MySQL 目标列 t_track_stats_daily.dt 是 DATE 类型（看板用 dt = CURDATE() / dt >= ? 查它）。
    // 必须输出 ISO 的 yyyy-MM-dd，否则 sink 的 setString() 会被 MySQL 判为非法 DATE 字面量
    // 并静默丢弃 —— 表会永远是空的（HeatmapAggregator 为同一原因已用 yyyy-MM-dd）。
    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    @Override
    public void flatMap(TrackEvent event, Collector<TrackStatsRecord> out) {
        if (event == null || event.getEventType() == null) {
            return;
        }

        String dt = event.getEventTime() != null ? event.getEventTime().format(DT_FORMATTER) : "unknown";
        int hour = event.getEventTime() != null ? event.getEventTime().getHour() : 0;
        String pageUrl = event.getPageUrl() != null ? event.getPageUrl() : "unknown";
        String deviceId = event.getDeviceId() != null ? event.getDeviceId() : "";
        int durationMs = event.getDurationMs() != null ? event.getDurationMs() : 0;

        out.collect(TrackStatsRecord.builder()
                .dt(dt)
                .hour(hour)
                .pageUrl(pageUrl)
                .eventType(event.getEventType())
                .deviceId(deviceId)
                .durationMs(durationMs)
                .build());
    }
}
