package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import java.time.format.DateTimeFormatter;

/**
 * 为每条事件产出一条待计数的明细（事件名 + 日期 + 小时）。
 *
 * dt 必须是 ISO 的 yyyy-MM-dd：MySQL 目标列 t_rt_event_stats_*.dt 是 DATE，
 * sink 用 setString() 绑这个值，写成 '20251126' 会被 MySQL 判为非法 DATE 字面量
 * 并**静默丢弃** —— 表会一直是空的，而作业不报任何错。
 */
public class TrackStatsAggregator implements FlatMapFunction<TrackEvent, TrackStatsRecord> {

    private static final long serialVersionUID = 1L;

    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    @Override
    public void flatMap(TrackEvent event, Collector<TrackStatsRecord> out) {
        if (event == null || event.getEventType() == null) {
            return;
        }
        // event_time 为空的事件**不进实时统计**。
        // 目标列 dt 是 DATE NOT NULL，没有时间就无法决定它属于哪一天：
        // 编一个 "unknown" 过去，要么被 MySQL 在严格模式下判为非法日期直接把
        // sink 打挂，要么被静默丢弃 —— 两种都比"这条不计数"更难排查。
        // 这类事件在数据集里不存在（event_time 是回放器的必需列），
        // 只有手工往 Kafka 里塞的消息才会没有，所以直接跳过并留这条注释。
        if (event.getEventTime() == null) {
            return;
        }

        out.collect(TrackStatsRecord.builder()
                .dt(event.getEventTime().format(DT_FORMATTER))
                .hour(event.getEventTime().getHour())
                .eventName(event.getEventType())
                .build());
    }
}
