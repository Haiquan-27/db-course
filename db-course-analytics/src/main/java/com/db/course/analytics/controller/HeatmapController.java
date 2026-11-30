package com.db.course.analytics.controller;

import com.db.course.analytics.model.ClickGridCell;
import com.db.course.analytics.service.AdsQueryService;
import com.db.course.analytics.support.QueryWindow;
import com.db.course.common.dto.ApiResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * 点击热力：广告位上点击落在屏幕的哪些位置。
 *
 * <p>坐标在 ADS 里已经归一化再分桶（{@code click_x / viewport_width}），所以不同屏幕
 * 尺寸的点击是可比的。响应锚定区间内最新的一天 —— 热力图是"某一天的屏幕长什么样"，
 * 把多天叠在一起只会得到一个中心模糊的团。
 */
@RestController
@RequestMapping("/api/analytics/heatmap")
@RequiredArgsConstructor
public class HeatmapController {

    private final AdsQueryService service;

    /** @param placement 广告位；不传返回全部（home_banner / home_recommend / search_top / order_success） */
    @GetMapping
    public ApiResponse<List<ClickGridCell>> heatmap(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(required = false) String placement) {
        QueryWindow w = QueryWindow.of(from, to);
        return ApiResponse.ok(service.clickGrid(w.from(), w.to(), placement));
    }

    /** 数据里实际出现过的广告位，供前端填选择器。 */
    @GetMapping("/placements")
    public ApiResponse<List<String>> placements(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to) {
        QueryWindow w = QueryWindow.of(from, to);
        return ApiResponse.ok(service.placements(w.from(), w.to()));
    }
}
