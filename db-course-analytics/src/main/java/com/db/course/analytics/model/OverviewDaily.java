package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 一天一行的平台级指标（对应 MySQL {@code ads_overview_daily}）。
 *
 * <p>字段顺序、名字、类型与 {@code files/schema/analytics.sql} 的 DDL 一一对应。
 * 查询用的是 <b>显式列名</b>而不是 {@code SELECT *}（见 AdsMapper.xml），所以 DDL 加一列
 * 不会让这里悄悄错位 —— 只会让这一列暂时拿不到，前端表现是"少一个指标"，而不是
 * "GMV 那一栏显示的是退款数"。
 *
 * <p>口径（与 DDL 的列注释一致，不在这里另立一套）：
 * <ul>
 *   <li>{@code dau} 就是"今天登录的用户数"。数据集原始事件里<b>没有 login</b>，
 *       DWD 层按"当天有会话"派生出一条 {@code login} 事件，所以登录用户数 == 活跃用户数
 *       （{@code dwd_event} 里 {@code event_name='login'} 的 uv 与这里逐日相等）</li>
 *   <li>{@code gmv} 只算已支付订单（{@code pay_time IS NOT NULL}），不是
 *       {@code status='paid'} —— 状态字段有 7 种取值，completed / delivering / refunded
 *       都带支付时间，按状态过滤会把它们全漏掉</li>
 *   <li>{@code arpu} = gmv / dau，{@code aov} = gmv / pay_cnt</li>
 * </ul>
 */
@Data
public class OverviewDaily {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    private Long pv;
    private Long sessions;
    private Long dau;
    private Long newUsers;
    private Long orderUsers;
    private Long orderCnt;
    private Long payUsers;
    private Long payCnt;
    private BigDecimal gmv;
    private BigDecimal arpu;
    private BigDecimal aov;
    private Long refundCnt;
}
