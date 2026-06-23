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
    private String dt;          // yyyyMMdd
    private String pageUrl;
    private String eventType;
    private String deviceId;
    private int durationMs;
}
