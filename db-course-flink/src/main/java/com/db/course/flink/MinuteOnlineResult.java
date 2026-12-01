package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 一个处理时间窗口里 (dt, minuteOfDay) 的去重设备数。
 *
 * 字段名与 MySQL t_rt_online_devices 的三列一一对应（dt / minute_of_day / online_uv），
 * 让 sink 的 flush() 不需要再做映射。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MinuteOnlineResult {
    /** yyyy-MM-dd。 */
    private String dt;
    /** 0-1439，UTC。 */
    private int minuteOfDay;
    private long onlineUv;
}
