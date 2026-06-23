package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Aggregated stats result emitted by StatsWindowFunction.
 * Represents one window's worth of aggregated stats for a (dt, pageUrl, eventType) key.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StatsWindowResult {
    private String dt;
    private String pageUrl;
    private String eventType;
    private long eventCount;
    private int uniqueDevices;
    private int avgDurationMs;
}
