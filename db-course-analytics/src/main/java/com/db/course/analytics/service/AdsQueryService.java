package com.db.course.analytics.service;

import com.db.course.analytics.mapper.AdsMapper;
import com.db.course.analytics.model.BoardMeta;
import com.db.course.analytics.model.ClickGridCell;
import com.db.course.analytics.model.DimensionMeta;
import com.db.course.analytics.model.DistributionBucket;
import com.db.course.analytics.model.EventDaily;
import com.db.course.analytics.model.FunnelStep;
import com.db.course.analytics.model.LeaderboardRow;
import com.db.course.analytics.model.OnlineDevicePoint;
import com.db.course.analytics.model.OverviewDaily;
import com.db.course.analytics.model.RealtimeEventStat;
import com.db.course.analytics.model.RetentionCohort;
import com.db.course.analytics.monitor.AnalyticsMetrics;
import com.db.course.analytics.support.QueryWindow;
import com.fasterxml.jackson.core.type.TypeReference;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * 预聚合查询：所有与具体用户无关的统计。
 *
 * <p>这一层的形状是"缓存 + 计时 + 一次 SQL"，刻意没有任何计算 —— 计算在 Spark 批处理里
 * 已经做完了（{@code AdsBuildJob} → {@code AdsToMySQLJob}），这里再算一遍就白费了
 * 提前聚合。唯一允许出现在这里的是拼装（把几张表的结果放进一个响应）和
 * 选择（窗口缺省值、榜单期次的日期换算）。
 *
 * <p>每个方法都走 {@link #timed}：把 (source=mysql, operation) 记进
 * {@code analytics_query_duration_seconds}，看板直接读这项指标。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AdsQueryService {

    private final AdsMapper mapper;
    private final AnalyticsCacheService cache;
    private final AnalyticsMetrics metrics;

    // =====================================================================
    // 缓存用的类型信息
    // =====================================================================
    // 必须显式写出来。用一个泛型方法 `private <T> T timed(..., Supplier<T>)` 配上
    // `new TypeReference<T>() {}` 看着更省事，但 T 在运行时是擦除的 —— Jackson 只会
    // 反序列化出 List<LinkedHashMap>，缓存命中时返回的对象和未命中时不是同一个类型，
    // 症状是"第一次打开页面正常，刷新之后字段全变成 null"。所以类型在这里是常量。
    private static final TypeReference<List<OverviewDaily>> T_OVERVIEW = new TypeReference<>() { };
    private static final TypeReference<List<EventDaily>> T_EVENTS = new TypeReference<>() { };
    private static final TypeReference<List<String>> T_STRINGS = new TypeReference<>() { };
    private static final TypeReference<List<Integer>> T_INTS = new TypeReference<>() { };
    private static final TypeReference<List<FunnelStep>> T_FUNNEL = new TypeReference<>() { };
    private static final TypeReference<List<DimensionMeta>> T_DIMENSIONS = new TypeReference<>() { };
    private static final TypeReference<List<DistributionBucket>> T_DISTRIBUTION = new TypeReference<>() { };
    private static final TypeReference<List<BoardMeta>> T_BOARDS = new TypeReference<>() { };
    private static final TypeReference<List<RetentionCohort>> T_RETENTION = new TypeReference<>() { };
    private static final TypeReference<List<ClickGridCell>> T_GRID = new TypeReference<>() { };
    private static final TypeReference<List<OnlineDevicePoint>> T_ONLINE = new TypeReference<>() { };
    private static final TypeReference<Map<String, Object>> T_MAP = new TypeReference<>() { };

    // =====================================================================
    // 总览
    // =====================================================================

    /** 区间内每天一行，前端画趋势 + 算"近 N 天汇总"。 */
    public List<OverviewDaily> overview(LocalDate from, LocalDate to) {
        return timed("overview", from + ".." + to, T_OVERVIEW,
                () -> mapper.selectOverview(from, to));
    }

    /**
     * 首页指标卡：最新一天的 T+1 数据 + 实时层当前的状态。
     *
     * <p>两块数据放在一个响应里，页面上并排显示"截至昨日"和"此刻"两个口径。
     *
     * <p><b>刻意不走 Redis 缓存</b>（与其它查询不同）：实时块是页面上唯一"每 30 秒
     * 都该变"的数字。整块缓存 5 分钟（ADS_CACHE_TTL 默认值）会让前端轮询每次拿到
     * 同一份快照 —— 面板看起来"不刷新"，而链路其实是通的。这里只有
     * 一行 overview + 三张小表，代价可以忽略；T+1 的 latest 也一并现取，
     * 它一天只变一次，不存在热点。
     */
    public Map<String, Object> home() {
        Timer.Sample sample = metrics.startQueryTimer();
        boolean ok = false;
        try {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("latest", mapper.selectLatestOverview());
            out.put("realtime", realtimeBlock());
            ok = true;
            return out;
        } finally {
            long nanos = metrics.stopQueryTimer(sample, "mysql", "home");
            if (!ok) {
                metrics.recordError("home");
            }
            log.debug("mysql[home] {} ms{}", nanos / 1_000_000L, ok ? "" : " (失败)");
        }
    }

    /**
     * 最新一天有数据的 dt，元数据接口用它回答"数据截至哪天"。
     *
     * <p>为什么不能直接用查询窗口的 {@code to}：窗口默认是"昨天为止"，但数据集
     * 固定结束在 2026-11-25，集群时钟走到 12 月时，窗口结束日是一张还没有分区的
     * 表 —— 顶栏会显示一个并不存在的日期。这里读的是 ADS 里真实存在的最后一行。
     * 表为空时返回 null（前端回退到窗口结束日并显示"—"）。
     */
    public String dataThrough() {
        OverviewDaily latest = mapper.selectLatestOverview();
        return latest == null || latest.getDt() == null ? null : latest.getDt().toString();
    }

    /**
     * 解析查询窗口。
     *
     * <p>from/to 都不传时，用 ADS 里实际存在的数据范围（最早一天..最新一天），
     * 而不是服务器时钟的"昨天往前 30 天"。分块回填是乱序/按历史顺序补数的：
     * 补出来的 chunk 可能落在一个固定的 30 天窗口之外，页面就会一直显示旧数据。
     * 锚定实际范围后，每写入一个 chunk，它天然落在默认窗口里，刷新即可见。
     */
    public QueryWindow window(String from, String to) {
        return window(from, to, QueryWindow.DEFAULT_DAYS);
    }

    public QueryWindow window(String from, String to, int defaultDays) {
        return QueryWindow.of(from, to, defaultDays,
                mapper.selectEarliestOverviewDt(), mapper.selectLatestOverviewDt());
    }

    // =====================================================================
    // 事件分析
    // =====================================================================

    public List<EventDaily> eventDaily(LocalDate from, LocalDate to, String eventName) {
        // eventName 必须进 key：漏了它，先看 page_view 再切到 pay，页面会因为命中缓存
        // 而继续显示 page_view 的曲线，且只有"切回去再切过来"才复现。
        String suffix = eventName == null || eventName.isBlank() ? "all" : eventName;
        return timed("event_daily", from + ".." + to + ":" + suffix, T_EVENTS,
                () -> mapper.selectEventDaily(from, to, eventName));
    }

    public List<String> eventNames(LocalDate from, LocalDate to) {
        return timed("event_names", from + ".." + to, T_STRINGS,
                () -> mapper.selectEventNames(from, to));
    }

    // =====================================================================
    // 漏斗
    // =====================================================================

    public List<FunnelStep> funnel(LocalDate from, LocalDate to, int windowDays) {
        return timed("funnel", from + ".." + to + ":w" + windowDays, T_FUNNEL,
                () -> mapper.selectFunnel(from, to, windowDays));
    }

    public List<Integer> funnelWindows() {
        return timed("funnel_windows", "all", T_INTS, mapper::selectFunnelWindows);
    }

    // =====================================================================
    // 分布
    // =====================================================================

    public List<DimensionMeta> dimensions(String subject) {
        String suffix = subject == null || subject.isBlank() ? "all" : subject;
        return timed("dimensions", suffix, T_DIMENSIONS, () -> mapper.selectDimensions(subject));
    }

    public List<DistributionBucket> distribution(LocalDate from, LocalDate to, int windowDays,
                                                 String subject, String dimension) {
        return timed("distribution", from + ".." + to + ":w" + windowDays + ":" + subject + ":" + dimension,
                T_DISTRIBUTION,
                () -> mapper.selectDistribution(from, to, windowDays, subject, dimension));
    }

    public List<Integer> distributionWindows() {
        return timed("distribution_windows", "all", T_INTS, mapper::selectDistributionWindows);
    }

    // =====================================================================
    // 排行榜
    // =====================================================================

    public List<BoardMeta> boards() {
        return timed("boards", "all", T_BOARDS, mapper::selectBoards);
    }

    /**
     * 某一期榜单。{@code dt} 为 null 时取该榜单最新一期。
     *
     * <p>响应里同时回显 {@code dt} 和 {@code dates}（最近若干期）：前端要展示
     * "上周的榜单"时得知道自己实际拿到的是哪一期 —— {@code period=week} 的 dt 是周一，
     * 使用者脑子里想的是"上周"，只有服务端把日期算出来回显，页面上才不会出现
     * "榜单日期 2026-11-23（周一）"跟标题"上周榜单"对不上的困惑。
     */
    public Map<String, Object> leaderboard(LocalDate dt, String period, String board, int topN) {
        int n = Math.max(1, Math.min(topN, 500));
        return timed("leaderboard", period + ":" + board + ":n" + n + ":" + (dt == null ? "latest" : dt),
                T_MAP, () -> {
                    LocalDate effective = dt != null ? dt : mapper.selectLatestLeaderboardDt(period, board);
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("dt", effective);
                    out.put("period", period);
                    out.put("board", board);
                    out.put("rows", effective == null
                            ? List.<LeaderboardRow>of()
                            : mapper.selectLeaderboard(effective, period, board, n));
                    out.put("dates", mapper.selectLeaderboardDates(period, board, 12));
                    return out;
                });
    }

    // =====================================================================
    // 留存
    // =====================================================================

    public List<RetentionCohort> retentionCohort(LocalDate from, LocalDate to, int maxDayN) {
        return timed("retention_cohort", from + ".." + to + ":d" + maxDayN, T_RETENTION,
                () -> mapper.selectRetentionCohort(from, to, maxDayN));
    }

    public List<Integer> retentionDays() {
        return timed("retention_days", "all", T_INTS, mapper::selectRetentionDays);
    }

    // =====================================================================
    // 点击热力
    // =====================================================================

    public List<ClickGridCell> clickGrid(LocalDate from, LocalDate to, String placement) {
        String suffix = placement == null || placement.isBlank() ? "all" : placement;
        return timed("click_grid", from + ".." + to + ":" + suffix, T_GRID,
                () -> mapper.selectClickGrid(from, to, placement));
    }

    public List<String> placements(LocalDate from, LocalDate to) {
        return timed("placements", from + ".." + to, T_STRINGS,
                () -> mapper.selectPlacements(from, to));
    }

    // =====================================================================
    // 实时层
    // =====================================================================

    /**
     * 实时层当前的样子。数据由 Flink 写，可能<b>一行都没有</b>（回放器没跑、Kafka 没数据、
     * 窗口还没触发）—— 这不是异常，所以返回 {@code available=false} 而不是抛错：一个
     * "实时部分暂时没有数据"的说明，比一个 500 有用得多。
     *
     * <p>不缓存：缓存一个"正在发生"的数字，等于把它变成"几分钟前的数字"。
     */
    private Map<String, Object> realtimeBlock() {
        LocalDate dt = mapper.selectLatestRealtimeDt();
        Map<String, Object> out = new LinkedHashMap<>();
        if (dt == null) {
            out.put("available", false);
            out.put("note", "实时数据尚未接入");
            return out;
        }
        List<RealtimeEventStat> daily = mapper.selectRealtimeDaily(dt);
        long total = daily.stream().mapToLong(s -> s.getCnt() == null ? 0L : s.getCnt()).sum();
        out.put("available", true);
        out.put("dt", dt);
        out.put("totalEvents", total);
        out.put("byEvent", daily);
        out.put("hourly", mapper.selectRealtimeHourly(dt));
        return out;
    }

    /**
     * 在线设备曲线上一次，顺带把最新值推进 Prometheus gauge —— 这是页面上唯一一个
     * "正在变"的数字，也是唯一值得单独告警的（曲线断了说明 Flink 那条腿断了）。
     * 同样不缓存。
     */
    public List<OnlineDevicePoint> onlineDevices() {
        Timer.Sample sample = metrics.startQueryTimer();
        try {
            LocalDate dt = mapper.selectLatestRealtimeDt();
            if (dt == null) {
                return List.of();
            }
            List<OnlineDevicePoint> points = mapper.selectOnlineDevices(dt);
            points.stream().reduce((a, b) -> b)
                    .ifPresent(p -> metrics.setOnlineDevices(p.getOnlineUv() == null ? 0 : p.getOnlineUv()));
            return points;
        } finally {
            metrics.stopQueryTimer(sample, "mysql", "online_devices");
        }
    }

    // =====================================================================
    // 计时 + 缓存
    // =====================================================================

    /**
     * 计时（必要时缓存）地跑一次 mapper 调用。
     *
     * @param cacheKeySuffix 除 from/to 之外<b>全部</b>影响结果的参数的拼装结果。
     *                       漏一个参数的后果不是慢，是错（见 eventDaily 的注释），
     *                       所以这里要求调用方显式给出，而不是我们猜一个默认值。
     */
    private <T> T timed(String operation, String cacheKeySuffix, TypeReference<T> type, Supplier<T> loader) {
        String key = cache.key(operation, cacheKeySuffix);
        Timer.Sample sample = metrics.startQueryTimer();
        boolean ok = false;
        try {
            T value = cache.getOrLoad(key, type, loader);
            ok = true;
            return value;
        } finally {
            long nanos = metrics.stopQueryTimer(sample, "mysql", operation);
            if (!ok) {
                metrics.recordError(operation);
            }
            log.debug("mysql[{}] {} ms{}", operation, nanos / 1_000_000L, ok ? "" : " (失败)");
        }
    }
}
