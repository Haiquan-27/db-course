package com.db.course.flink;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.HashSet;
import java.util.Set;

/**
 * 把一窗内 (dt, minuteOfDay) 的设备明细去重计数。
 *
 * 为什么这里可以做"去重"而 StatsWindowFunction 明确不做：这一窗的
 * key 已经是一个具体的分钟（dt|minuteOfDay），窗口里的记录加起来就是那一分钟
 * 的全部事件，集合大小就是该分钟的在线设备数。Stats 那边 key 是事件名，
 * 窗口内去重用户数会跨分钟、跨事件地打架，所以它只数条数。
 *
 * 是否精确：这是**精确去重**，不是 Redis HLL 的估计值。代价是窗口状态里
 * 装一个分钟的设备 id —— 每天约 4.6M 事件，每分钟设备量在几百到几千，
 * 完全放得下。Redis 的 HLL 仍然按小时维护，供别的口径使用。
 */
public class MinuteOnlineWindowFunction extends ProcessWindowFunction<
        TrackDeviceRecord, MinuteOnlineResult, String, TimeWindow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void process(String key,
                        Context ctx,
                        Iterable<TrackDeviceRecord> records,
                        Collector<MinuteOnlineResult> out) {
        Set<String> devices = new HashSet<>();
        for (TrackDeviceRecord r : records) {
            if (r.getDeviceId() != null && !r.getDeviceId().isEmpty()) {
                devices.add(r.getDeviceId());
            }
        }
        if (devices.isEmpty()) {
            return;
        }

        // key = "yyyy-MM-dd|minuteOfDay"，段数是固定的 2 段。
        String[] parts = key.split("\\|", 2);
        int minute = -1;
        if (parts.length == 2) {
            try {
                minute = Integer.parseInt(parts[1]);
            } catch (NumberFormatException ignored) {
                minute = -1;
            }
        }
        if (minute < 0 || minute > 1439 || parts.length != 2) {
            return;
        }

        out.collect(MinuteOnlineResult.builder()
                .dt(parts[0])
                .minuteOfDay(minute)
                .onlineUv(devices.size())
                .build());
    }
}
