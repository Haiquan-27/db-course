package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 一条"某设备在第 dt 天的第 minuteOfDay 分钟里出现过"的明细。
 *
 * 在线设备数要的是**去重设备数**，所以下游按 (dt, minuteOfDay) 做窗口，
 * 窗口函数只留 deviceId 的集合。比 TrackStatsRecord 多一个 deviceId 字段，
 * 也因为如此它只服务 t_rt_online_devices 这一张表，不参与事件计数。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TrackDeviceRecord {
    /** yyyy-MM-dd（MySQL DATE 字面量，事件时间按 UTC 解释）。 */
    private String dt;
    /** 0-1439，UTC。 */
    private int minuteOfDay;
    private String deviceId;
}
