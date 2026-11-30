package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.time.LocalDate;

/**
 * 实时在线设备数的分钟点（对应 MySQL {@code t_rt_online_devices}）。
 *
 * <p>这是整条链路上<b>唯一</b>一个"正在发生"的数字：Flink 把每条事件的 device_id
 * 扔进 Redis HyperLogLog，按分钟取一次去重基数落盘。它不是精确值 —— HLL 的标准误差
 * 约 0.81%，所以"在线 12345 台"和"在线 12350 台"没有区别。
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
