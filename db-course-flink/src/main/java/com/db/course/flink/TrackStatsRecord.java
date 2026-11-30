package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 一条待聚合的实时统计明细 —— TrackStatsAggregator 为每条事件吐一条，
 * 下游按 (dt[, hour], eventName) 做处理时间窗口计数。
 *
 * 相比改造前少了 pageUrl / deviceId / durationMs 三个维度：
 * 实时看板只需要回答"今天各类事件各发生了多少次"，
 * 页面粒度、去重设备数这些属于 ADS 的活（Spark 批处理算得更准，
 * 而且不受水位线和重启影响）。实时表窄一点，写入也快一点。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TrackStatsRecord {
    /** yyyy-MM-dd（MySQL DATE 字面量，见 TrackStatsAggregator 里的注释） */
    private String dt;
    /** 0-23，事件发生的小时（UTC）；daily 路径不用这个字段 */
    private int hour;
    /** 数据集的事件名：page_view/click/… */
    private String eventName;
}
