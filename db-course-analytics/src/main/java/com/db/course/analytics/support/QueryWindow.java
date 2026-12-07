package com.db.course.analytics.support;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;

/**
 * 一次查询的时间窗口：{@code [from, to]}，两端都含。
 *
 * <p>存在的理由是<b>默认值必须只有一处</b>。每个 controller 都写一遍
 * "不传就从 30 天前开始"，迟早会有一个写成 7 天、一个写成 90 天，而页面上的表现是
 * "两个标签页的数字对不上"，排查时没人会想到去看 controller。
 *
 * <p>基准日是<b>昨天</b>（UTC）：整条链路的目标时效是 T+1，所以"默认查最近 30 天"
 * 正确的意思是"最近 30 个已经算完的天"，含今天只会让最后一天永远是半截的空柱子。
 *
 * <p>用 UTC 而不是 {@code LocalDate.now()}：数据集全程 UTC，容器时区是
 * Asia/Shanghai，用本地时区会让窗口在每天 08:00 之前整体偏一天 —— 这个偏移只在
 * 早上出现，是最不容易被复现的那类问题。
 */
public record QueryWindow(LocalDate from, LocalDate to) {

    /** 页面默认看最近 30 天 —— 够看出趋势，又不至于让首屏拉 365 个点。 */
    public static final int DEFAULT_DAYS = 30;

    /**
     * 窗口跨度上限。
     *
     * <p>数据只有 365 天，理论上再宽也只是"查了个寂寞"。设这个上限是为了拦住
     * {@code from=1900-01-01} 这类手抖/试探：MySQL 侧确实几乎不花代价，但响应会带上
     * 几十万个点，把失败从服务端（一条清楚的报错）推到客户端（页面卡死）。
     */
    public static final int MAX_SPAN_DAYS = 800;

    public static QueryWindow of(String from, String to) {
        return of(from, to, DEFAULT_DAYS);
    }

    public static QueryWindow of(String from, String to, int defaultDays) {
        return of(from, to, defaultDays, null, null);
    }

    /**
     * 带上"ADS 里实际有数据的日期范围"的版本。
     *
     * <p>默认窗口不能永远锚在服务器时钟的"昨天"：分块回填是按历史顺序补数的，
     * 最新已算出的日期（{@code availableTo}）往往早于集群当前日期，而最早一天
     * （{@code availableFrom}）又远在一年前。若仍按"昨天往前 30 天"取默认值，
     * 补出来的数据会落在窗口之外，页面看起来"什么都没变"。
     *
     * <p>因此：<b>from/to 都不传时</b>，直接用 {@code [availableFrom, availableTo]}
     * —— 每跑完一个 chunk 写入 MySQL，它天然落在这个窗口里，刷新即可见；
     * 只要显式传了 to 而没传 from，仍按原来的"to 往前 defaultDays 天"。
     */
    public static QueryWindow of(String from, String to, int defaultDays,
                                 LocalDate availableFrom, LocalDate availableTo) {
        LocalDate asOf = LocalDate.now(ZoneOffset.UTC).minusDays(1);
        LocalDate fallbackTo = availableTo != null ? availableTo : asOf;
        LocalDate end = isBlank(to) ? fallbackTo : parse("to", to);
        LocalDate start;
        if (!isBlank(from)) {
            start = parse("from", from);
        } else if (isBlank(to) && availableFrom != null) {
            start = availableFrom;
        } else {
            start = end.minusDays(Math.max(1, defaultDays) - 1L);
        }

        if (start.isAfter(end)) {
            throw new IllegalArgumentException("from(" + start + ") 不能晚于 to(" + end + ")");
        }
        long span = ChronoUnit.DAYS.between(start, end) + 1;
        if (span > MAX_SPAN_DAYS) {
            throw new IllegalArgumentException(
                    "窗口跨度 " + span + " 天，超过上限 " + MAX_SPAN_DAYS + " 天（数据集只有 365 天）");
        }
        return new QueryWindow(start, end);
    }

    /** 缓存 key 用的一段稳定文本。 */
    public String key() {
        return from + ".." + to;
    }

    public int days() {
        return (int) ChronoUnit.DAYS.between(from, to) + 1;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static LocalDate parse(String name, String raw) {
        try {
            return LocalDate.parse(raw.trim());
        } catch (DateTimeParseException e) {
            // 把参数的原始值放进消息里。前端传了 "2026-13-01" 时，报错必须能让人一眼
            // 看出是哪个参数、错在哪，而不是一句 "Failed to parse date"。
            throw new IllegalArgumentException(
                    name + "='" + raw + "' 不是合法日期，需要 yyyy-MM-dd（UTC）");
        }
    }
}
