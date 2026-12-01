package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.time.LocalDate;

/**
 * 实时在线设备数的分钟点（对应 MySQL {@code t_rt_online_devices}）。
 *
 * <p>这是整条链路上<b>唯一</b>一个"正在发生"的数字：Flink 在每分钟的处理窗口里
 * 对 device_id 精确去重，一个事件分钟落一行。Redis 的小时级 HyperLogLog 仍然保留，
 * 但它只提供小时粒度，不再写这张表。
 *
 * <p>口径也是设备不是人：匿名会话有 device_id 但没有 user_id，而没绑手机的用户
 * 一人可能多设备。这个数只用来画"此刻的曲线形状"。
 */
@Data
public class OnlineDevicePoint {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    /** 0-1439（UTC）。 */
    private Integer minuteOfDay;

    private Long onlineUv;
}
