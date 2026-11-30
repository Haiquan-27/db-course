package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 事件分析：{@code dt × event_name}（对应 MySQL {@code ads_event_daily}）。
 *
 * <p>回答"今天登录的用户有多少""今天购买的用户有多少"这类问题 —— {@code event_name}
 * 一共 <b>12 种</b>：数据集的 10 种（page_view / click / scroll / search / filter_change /
 * add_to_cart / form_submit / pay / refund / js_error）+ DWD 派生的 2 种：
 * <ul>
 *   <li>{@code login} —— 每个"当天有会话"的用户派生一条，见 {@link OverviewDaily#getDau()}；
 *       所以 uv(login) ≡ dau</li>
 *   <li>{@code order} —— 由 {@code dwd_order} 派生，{@code event_id = order:<order_id>}，
 *       与实时腿回放的 order 事件共用同一个 id（两腿靠 event_id 去重收敛）</li>
 * </ul>
 *
 * <p>{@code deviceUv} 与 {@code uv} 口径不同：{@code uv} 按补回后的 {@code user_id} 去重，
 * {@code deviceUv} 按 {@code device_id} 去重。一台设备先后换过账号，或者一个用户用过多台
 * 设备，都会让两个数不相等 —— 这不是数据缺陷，是两个维度。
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
