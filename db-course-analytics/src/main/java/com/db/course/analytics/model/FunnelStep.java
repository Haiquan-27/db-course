package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 漏斗的一步（对应 MySQL {@code ads_funnel_daily}）。
 *
 * <p>步骤：1 注册 → 2 登录 → 3 浏览 → 4 下单 → 5 支付。
 *
 * <p><b>每一步的 {@code users} 都是"截至该步累计完成的去重用户数"</b>，所以沿
 * {@code stepNo} 单调不增。单调性<b>不是</b>查询时用 MIN 拼出来的，而是 ADS 侧按
 * {@code S_k = S_{k-1} ∩ T_k} 的链式交集算好的 —— DWD 里只有"这一天的行为事实"，
 * 单独看某一步的人数会大于上一步（今天首次浏览但昨天就注册的人），直接用会画出
 * 一个"越走人越多"的漏斗。
 *
 * <p>{@code stepRate} 的分母是上一步（"这一步流失了多少"），
 * {@code overallRate} 的分母恒为第 1 步（整体转化），第 1 步的 stepRate = 1。
 */
@Data
public class FunnelStep {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    /** 统计窗口天数：1=当日，7/30=滚动窗口。同一个 dt 只保留一份口径。 */
    private Integer windowDays;

    /** 1=注册 2=登录 3=浏览 4=下单 5=支付 */
    private Integer stepNo;

    private String stepName;
    private Long users;
    private BigDecimal stepRate;
    private BigDecimal overallRate;
}
