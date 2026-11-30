package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 排行榜的一行（对应 MySQL {@code ads_leaderboard}）。
 *
 * <p>回答"上周的大R用户都是谁"这类问题：{@code dt × period × board} 下的 Top-N 榜单。
 * 榜单有：user_amount(大R) / user_order_cnt / restaurant_gmv / city_gmv / item_sales。
 *
 * <p>{@code dt} 是榜单统计日：{@code period=week} 取该周<b>周一</b>，
 * {@code month} 取 1 号 —— 所以按 dt 查"上一周的榜单"必须先算出那个周一，
 * 不能拿今天的日期直接等值匹配。
 *
 * <p>{@code prevRank} 为 null = 新上榜（上期没有这一项），不是"没变化"。
 * {@code rankDelta = prevRank - rank}，正数表示名次上升。前端不要自己算这个差值 ——
 * 两边各算一次，总有一次会写成 {@code rank - prevRank} 而符号相反。
 */
@Data
public class LeaderboardRow {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    /** day / week / month */
    private String period;

    /** user_amount / user_order_cnt / restaurant_gmv / city_gmv / item_sales */
    private String board;

    private String boardCn;

    /** 维度项 id（user_id / restaurant_id / city / item_id）。 */
    private String dimKey;

    /** 维度项展示名（昵称 / 店名 / 菜名），前端直接显示，不用再查一次维表。 */
    private String dimName;

    private BigDecimal metricValue;

    /** 指标单位：元 / 单 / 份。 */
    private String metricUnit;

    /** 本期名次，从 1 开始。字段名在 Java 侧是 rank，映射到 MySQL 的反引号列 `rank`。 */
    private Integer rank;

    /** 上期名次，null = 新上榜。 */
    private Integer prevRank;

    /** prevRank - rank，正 = 上升；任一侧为 null 时该列为 null。 */
    private Integer rankDelta;
}
