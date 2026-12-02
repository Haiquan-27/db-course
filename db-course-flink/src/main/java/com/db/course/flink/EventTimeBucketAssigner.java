package com.db.course.flink;

import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.DateTimeBucketAssigner;

import java.time.ZoneId;

/**
 * 按**事件时间**给 ods.track_stream 分桶，产出 Hive 风格目录 dt=YYYY-MM-DD。
 *
 * 为什么不能直接用 {@link DateTimeBucketAssigner}：
 *   它的 getBucketId 取的是 {@code context.currentProcessingTime()} —— **处理时间**，
 *   不是元素的事件时间。实时回放"当天"数据时两者恰好是同一天，看不出区别；
 *   但本项目的常态是回放器按倍速补历史（speed=3600x 重放某一天），这时
 *   事件时间是那一天、处理时间是今天，于是整批数据被写进 dt=今天。
 *   而 dwd-build 是按事件日分区读的（WHERE dt BETWEEN ...），批腿窗口里
 *   ods.track_stream 一个分区都选不中 —— 实测：4,882 万行回放数据全部落在
 *   dt=2026-12-01/02，而它们的事件时间是 2026-11-25，dwd_event.event_source
 *   于是只有 batch/derived，实时腿这一路等于白跑（作业还照样 RUNNING）。
 *
 * 事件时间是 UTC 字符串（见 {@link TrackEventRow#event_time}），所以桶也按 UTC 切。
 */
public class EventTimeBucketAssigner implements BucketAssigner<TrackEventRow, String> {

    private static final long serialVersionUID = 1L;

    /** 解析不出事件时间的行按处理时间兜底：脏数据照样落盘，不丢。 */
    private final DateTimeBucketAssigner<TrackEventRow> fallback =
            new DateTimeBucketAssigner<>("'dt='yyyy-MM-dd", ZoneId.of("UTC"));

    @Override
    public String getBucketId(TrackEventRow element, Context context) {
        String t = element == null ? null : element.event_time;
        // TrackEventRow.event_time 来自 LocalDateTime.toString()，恒为
        // yyyy-MM-ddTHH:mm[...]，前 10 位就是日期。只做形状校验、不做 parse：
        // 每个元素都 parse 一遍会在 4800 万量级上白烧 CPU。
        if (t != null && isIsoDatePrefix(t)) {
            return "dt=" + t.substring(0, 10);
        }
        return fallback.getBucketId(element, context);
    }

    /** 前 10 位是不是 yyyy-MM-dd。 */
    private static boolean isIsoDatePrefix(String s) {
        if (s.length() < 10) return false;
        for (int i = 0; i < 10; i++) {
            char c = s.charAt(i);
            if (i == 4 || i == 7) {
                if (c != '-') return false;
            } else if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    /**
     * 复用 DateTimeBucketAssigner 的序列化器：桶 id 就是一个 String，格式也一致
     * （dt=YYYY-MM-DD）。这样就不必依赖 Flink 内部那个 String 序列化器的类名 ——
     * 它跨版本改过包名，而 {@link DateTimeBucketAssigner} 的公开 API 是稳定的。
     */
    @Override
    public SimpleVersionedSerializer<String> getSerializer() {
        return fallback.getSerializer();
    }
}
