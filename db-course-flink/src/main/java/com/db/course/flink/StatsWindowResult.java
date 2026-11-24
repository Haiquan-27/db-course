package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Aggregated stats result emitted by StatsWindowFunction.
 * Represents one window's worth of aggregated stats for a
 * (dt, pageUrl, eventType) key —— daily 粒度；hourly 粒度时为
 * (dt, hour, pageUrl, eventType)，hour 为 0-23，daily 路径为 -1。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StatsWindowResult {
    private String dt;
    @Builder.Default
    private int hour = -1;
    private String pageUrl;
    private String eventType;
    private long eventCount;
    private int uniqueDevices;
    private int avgDurationMs;
}
