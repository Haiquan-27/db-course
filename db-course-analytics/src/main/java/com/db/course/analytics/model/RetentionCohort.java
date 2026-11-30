package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 留存队列的一个格子（对应 MySQL {@code ads_retention_cohort}）。
 *
 * <p><b>第 0 天是"首次活跃日"，不是注册日。</b> 数据集里注册与首次活跃可以差好几天
 * （注册完隔周才回来），拿注册日当第 0 天会让 day_0 自己都不是 100% —— 一个连自己
 * 都不满足的留存矩阵读起来没有意义。
 *
 * <p>{@code retainedUsers} 恒 &lt;= {@code cohortSize}（AdsBuildJob 里是硬断言）。
 * 若某队列的观测窗口还没走完（首活日 + N 天 > 数据末端），第 N 天记 0 但含义是
 * <b>未观测</b>而非流失 —— 所以不要对最近几天的队列比较 d30。
 */
@Data
public class RetentionCohort {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate cohortDate;

    /** 第 N 日，0 = 当日。 */
    private Integer dayN;

    private Long cohortSize;
    private Long retainedUsers;
    private BigDecimal retentionRate;
}
