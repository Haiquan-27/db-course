package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * POJO representing a track event record for stats aggregation.
 * Emitted by TrackStatsAggregator for every valid TrackEvent.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TrackStatsRecord {
    private String dt;          // yyyy-MM-dd（MySQL DATE 字面量，见 TrackStatsAggregator）
    private int hour;           // 0-23，事件发生小时（t_track_stats_hourly 用；daily 路径忽略）
    private String pageUrl;
    private String eventType;
    private String deviceId;
    private int durationMs;
}
