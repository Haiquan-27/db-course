package com.db.course.flink;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * 把窗口内的明细数成条数。
 *
 * key 的两种形状由调用方决定，这里只负责按 key 回填 dt / hour / eventName：
 *   daily : "dt|eventName"            （2 段）
 *   hourly: "dt|hour|eventName"       （3 段）
 * 用**段数**区分粒度，不用位置猜测；两种形状都由 TrackEventStatsJob 里
 * 紧挨着的两处 keyBy 生成，改一处必须改另一处。
 *
 * 这里刻意不做去重用户数：窗口内去重需要把整个窗口的 user_id 装进状态，
 * 而实时看板要的是"事件量在动"。去重用户数（uv）由 ADS 批处理用全量数据算，
 * 那才是能对得上账的口径 —— 两处都算、口径不同，只会让人不知道该信哪个。
 */
public class StatsWindowFunction extends ProcessWindowFunction<
        TrackStatsRecord, StatsWindowResult, String, TimeWindow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void process(String key,
                        Context ctx,
                        Iterable<TrackStatsRecord> records,
                        Collector<StatsWindowResult> out) {
        long cnt = 0;
        for (TrackStatsRecord ignored : records) {
            cnt++;
        }
        if (cnt == 0) {
            return;
        }

        String[] parts = key.split("\\|", 3);
        String dt = parts.length > 0 ? parts[0] : "";
        int hour = -1;
        String eventName;
        if (parts.length >= 3) {
            hour = parseHour(parts[1]);
            eventName = parts[2];
        } else {
            eventName = parts.length > 1 ? parts[1] : "";
        }

        // hour 维度里事件名可能自带 '|'（数据集的 event_name 没有，但别假设），
        // 所以 split 的 limit=3 让最后一段吃掉剩下的全部。
        out.collect(StatsWindowResult.builder()
                .dt(dt)
                .hour(hour)
                .eventName(eventName)
                .cnt(cnt)
                .build());
    }

    private static int parseHour(String s) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            return -1;
        }
    }
}
