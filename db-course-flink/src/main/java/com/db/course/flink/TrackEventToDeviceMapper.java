package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * 为每条事件产出一条 (dt, minuteOfDay, deviceId) 明细，给分钟级在线设备聚合用。
 *
 * 用 FlatMap 而不是 Map + 下游 filter：没有 deviceId 的事件直接不吐出，
 * 免得 null 记录进 keyBy 的 key 抽取函数里变成 NullPointerException
 * （那会让整个源算子重启，代价远高于这里多做一次判断）。
 *
 * dt 必须是 ISO 的 yyyy-MM-dd —— 目标列是 MySQL DATE，写成 '20251126'
 * 会被判为非法日期字面量静默丢弃（同一个坑见 TrackStatsAggregator 的注释）。
 */
public class TrackEventToDeviceMapper implements FlatMapFunction<TrackEvent, TrackDeviceRecord> {

    private static final long serialVersionUID = 1L;

    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    @Override
    public void flatMap(TrackEvent event, Collector<TrackDeviceRecord> out) {
        if (event == null) {
            return;
        }
        String deviceId = event.getDeviceId();
        if (deviceId == null || deviceId.isEmpty()) {
            return;
        }
        LocalDateTime eventTime = event.getEventTime();
        if (eventTime == null) {
            // 没有事件时间就决定不了落在哪一分钟；编一个值进表只会污染曲线。
            return;
        }

        out.collect(TrackDeviceRecord.builder()
                .dt(eventTime.format(DT_FORMATTER))
                .minuteOfDay(eventTime.getHour() * 60 + eventTime.getMinute())
                .deviceId(deviceId)
                .build());
    }
}
