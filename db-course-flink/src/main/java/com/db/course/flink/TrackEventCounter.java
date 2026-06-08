package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Lightweight counter POJO derived from TrackEvent for Redis aggregation.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TrackEventCounter {
    private String eventType;
    private String dt;        // yyyyMMdd
    private String hour;      // HH
    private String deviceId;
}
