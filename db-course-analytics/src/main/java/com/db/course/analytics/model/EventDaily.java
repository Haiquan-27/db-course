package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 事件分析：{@code dt × event_name}（对应 MySQL {@code ads_event_daily}）。
 *
 * <p>回答"今天登录的用户有多少""今天购买的用户有多少"这类问题 —— 数据集里的
 * {@code event_name} 一共 8 种：page_view / click / scroll / search / add_to_cart /
 * form_submit / pay / refund。没有 login：登录按"当天有会话"计，
 * 见 {@link OverviewDaily#getDau()}。
 *
 * <p>{@code deviceUv} 可能与 {@code uv} 不等：约 15% 的事件是匿名会话，
 * {@code device_id} 为空，去重设备数统计不到它们。
 */
@Data
public class EventDaily {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    private String eventName;
    private Long pv;
    private Long uv;
    private Long deviceUv;
    private Long sessions;
    /** pv / uv：人均触发强度。uv=0 时为 0，不会出现除零的 null。 */
    private BigDecimal eventsPerUser;
}
