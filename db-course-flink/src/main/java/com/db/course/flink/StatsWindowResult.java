package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 一个处理时间窗口聚合出来的实时计数。
 *
 * hour 为 -1 表示 daily 粒度（t_rt_event_stats_daily 没有小时列）；
 * 0-23 表示 hourly 粒度。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StatsWindowResult {
    private String dt;
    @Builder.Default
    private int hour = -1;
    private String eventName;
    private long cnt;
}
