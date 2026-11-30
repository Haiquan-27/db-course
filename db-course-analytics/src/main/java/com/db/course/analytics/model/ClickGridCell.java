package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.Data;

import java.time.LocalDate;

/**
 * 点击热力的一格（对应 MySQL {@code ads_click_grid}）。
 *
 * <p>坐标已经<b>归一化</b>再分桶：{@code click_x / viewport_width} 落到 0-1，
 * 再乘网格分辨率。同一个原始坐标 (1200, 800) 在 1920×1080 上是中间偏上、
 * 在 1280×800 上已经出屏了，不同屏幕尺寸的裸像素坐标放一起不可比。
 *
 * <p>{@code users} 可能小于 {@code clicks}：约 15% 的事件是匿名会话，没有 device_id。
 * 两者都在，前端可以自己选择口径。
 */
@Data
public class ClickGridCell {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    /** 广告位：home_banner / home_recommend / search_top / order_success。 */
    private String placement;

    /** 横向网格序号 0..gridSize-1。 */
    private Integer gridX;

    /** 纵向网格序号 0..gridSize-1。 */
    private Integer gridY;

    /** 网格分辨率（每边格数），前端画热力图要按它把格子铺开。 */
    private Integer gridSize;

    private Long clicks;
    private Long users;
}
