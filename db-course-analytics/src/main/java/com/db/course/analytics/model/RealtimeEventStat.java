package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.time.LocalDate;

/**
 * 实时事件计数（对应 MySQL {@code t_rt_event_stats_daily} / {@code t_rt_event_stats_hourly}）。
 *
 * <p>这两张表由 Flink 直接写，{@link EventDaily} 则是另一套口径：{@code ads_event_daily}
 * 是 Spark 批处理按**事件时间**算的、T+1；这里的是 Flink 按**处理时间**窗口滚出来的、
 * 延迟以秒计。两个数字放在同一个页面上时对不齐是正常的 —— 不是 bug，是口径不同。
 *
 * <p>{@code hourOfDay} 为 null 表示这一行是"按日"口径（日表），非 null 则是小时表。
 * 之所以用同一个类：两张表只差一个维度列，分成两个类会多出一套几乎相同的转换代码。
 */
@Data
public class RealtimeEventStat {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    /** 0-23（UTC）；null = 按日汇总。 */
    private Integer hourOfDay;

    private String eventName;

    private Long cnt;
}
