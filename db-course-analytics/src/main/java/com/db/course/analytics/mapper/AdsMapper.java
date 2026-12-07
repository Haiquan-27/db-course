package com.db.course.analytics.mapper;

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
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDate;
import java.util.List;

/**
 * ADS 汇总层 + 实时层的读取入口（预聚合）。
 *
 * <p>每条语句都用<b>显式列名</b>，不用 {@code SELECT *}：列的物理顺序属于
 * {@code files/schema/analytics.sql}，这里的顺序属于响应体契约。用 {@code *} 会让
 * "DDL 中间插了一列"直接变成"响应里的字段整体错位"—— 那种 bug 不会报错，只会让
 * GMV 那一栏显示退款数。列名写全了，加列只是"少一个指标"。
 *
 * <p>所有 {@code dt} 参数都是 UTC 日期（数据集全程 UTC），走
 * {@link java.time.LocalDate}，由 mybatis-spring-boot-starter 自带的 JSR-310
 * TypeHandler 映射到 MySQL DATE。传字符串会因时区在 JDBC 层整体偏 8 小时。
 */
@Mapper
public interface AdsMapper {

    // ------------------------------------------------------------------
    // 总览
    // ------------------------------------------------------------------

    List<OverviewDaily> selectOverview(@Param("from") LocalDate from, @Param("to") LocalDate to);

    /** 最新一天的平台指标；表为空时返回 null（前端据此显示"还没有数据"而不是 0001-01-01）。 */
    OverviewDaily selectLatestOverview();

    /** ADS 里最早的一天；表为空时返回 null。默认查询窗口的起点用它，而不是服务器时钟。 */
    LocalDate selectEarliestOverviewDt();

    /** ADS 里最新的一天；表为空时返回 null。默认查询窗口的终点用它。 */
    LocalDate selectLatestOverviewDt();

    // ------------------------------------------------------------------
    // 事件分析
    // ------------------------------------------------------------------

    List<EventDaily> selectEventDaily(@Param("from") LocalDate from,
                                     @Param("to") LocalDate to,
                                     @Param("eventName") String eventName);

    /** 实际出现过的事件名（10 个原生 + 派生的 login/order），用于前端事件选择器 —— 不在前端硬编码常量。 */
    List<String> selectEventNames(@Param("from") LocalDate from, @Param("to") LocalDate to);

    // ------------------------------------------------------------------
    // 漏斗分析
    // ------------------------------------------------------------------

    List<FunnelStep> selectFunnel(@Param("from") LocalDate from,
                                  @Param("to") LocalDate to,
                                  @Param("windowDays") int windowDays);

    List<Integer> selectFunnelWindows();

    // ------------------------------------------------------------------
    // 分布分析
    // ------------------------------------------------------------------

    List<DimensionMeta> selectDimensions(@Param("subject") String subject);

    /**
     * 某一个 {@code (subject, dimension, windowDays)} 的分布。
     *
     * <p>锚定到区间内<b>最新</b>的 dt，而不是把区间内每一天都返回：窗口口径（如
     * "上个月内登录天数分布"）本身就是一个跨日的快照，按天返回 N 份会让人误以为
     * 它是一条趋势线。返回行的 {@code dt} 就是实际用的统计日，前端直接显示它。
     */
    List<DistributionBucket> selectDistribution(@Param("from") LocalDate from,
                                                @Param("to") LocalDate to,
                                                @Param("windowDays") int windowDays,
                                                @Param("subject") String subject,
                                                @Param("dimension") String dimension);

    List<Integer> selectDistributionWindows();

    // ------------------------------------------------------------------
    // 排行榜
    // ------------------------------------------------------------------

    List<BoardMeta> selectBoards();

    List<LeaderboardRow> selectLeaderboard(@Param("dt") LocalDate dt,
                                           @Param("period") String period,
                                           @Param("board") String board,
                                           @Param("topN") int topN);

    /**
     * 某榜单最新的统计日。
     *
     * <p>必须单独问一次而不是在排行榜 SQL 里写 {@code MAX(dt)} 子查询：
     * {@code period=week} 的 dt 是那一周的<b>周一</b>，{@code month} 是 1 号 ——
     * 想查"上周榜单"的人手里只有"今天"，选日期这一步没法省。让服务端算出来
     * 一并回显，比让前端自己去推周一更不容易错。
     */
    LocalDate selectLatestLeaderboardDt(@Param("period") String period, @Param("board") String board);

    /** 可选的历史期次（榜单一期一行），用于前端回看。 */
    List<LocalDate> selectLeaderboardDates(@Param("period") String period,
                                           @Param("board") String board,
                                           @Param("limit") int limit);

    // ------------------------------------------------------------------
    // 留存分析
    // ------------------------------------------------------------------

    List<RetentionCohort> selectRetentionCohort(@Param("from") LocalDate from,
                                                @Param("to") LocalDate to,
                                                @Param("maxDayN") int maxDayN);

    List<Integer> selectRetentionDays();

    // ------------------------------------------------------------------
    // 点击热力
    // ------------------------------------------------------------------

    /** 锚定区间内最新的 dt —— 热力图是"某一天的屏幕长什么样"，累加多天没有意义。 */
    List<ClickGridCell> selectClickGrid(@Param("from") LocalDate from,
                                        @Param("to") LocalDate to,
                                        @Param("placement") String placement);

    List<String> selectPlacements(@Param("from") LocalDate from, @Param("to") LocalDate to);

    // ------------------------------------------------------------------
    // 实时层（Flink 直写）
    // ------------------------------------------------------------------

    LocalDate selectLatestRealtimeDt();

    List<RealtimeEventStat> selectRealtimeDaily(@Param("dt") LocalDate dt);

    List<RealtimeEventStat> selectRealtimeHourly(@Param("dt") LocalDate dt);

    List<OnlineDevicePoint> selectOnlineDevices(@Param("dt") LocalDate dt);
}
