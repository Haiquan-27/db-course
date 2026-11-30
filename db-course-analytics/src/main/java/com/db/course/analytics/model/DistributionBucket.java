package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 分布分析的一个区间（对应 MySQL {@code ads_distribution}）。
 *
 * <p>回答"上个月内不同登录天数区间的用户占比分别是多少"这类问题：按
 * {@code subject × dimension} 把主体分到若干区间，每个区间一行。
 * 同一 {@code (dt, windowDays, subject, dimension)} 下 {@code ratio} 之和 ≈ 1。
 *
 * <p>前端排序一律用 {@code bucketOrder}，<b>不要</b>按 {@code bucket} 字符串排 ——
 * '1-3天' / '4-7天' / '8-14天' 的字典序是乱的（'8' < '4'）。
 */
@Data
public class DistributionBucket {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    private Integer windowDays;

    /** 分析主体：user / order / event */
    private String subject;

    /** 分析维度：active_days / event_cnt / amount / active_hour / device_type / city / … */
    private String dimension;

    /** 维度中文名，前端直接显示（不在前端维护一份中英对照表）。 */
    private String dimensionCn;

    /** 区间标签，如 '7-14天' / '100-500元' / '华东'。 */
    private String bucket;

    private Integer bucketOrder;
    private Long users;
    private BigDecimal ratio;
}
