package com.db.course.analytics.controller;

import com.db.course.analytics.model.DimensionMeta;
import com.db.course.analytics.model.DistributionBucket;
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
 * 分布分析：按分析主体的事件完成次数、天数或属性聚合，划分区间，看各区间用户数与占比。
 *
 * <p>典型问题："上个月内不同登录天数区间的用户占比分别是多少？"
 * ⇒ {@code subject=user, dimension=active_days, window=30}。
 *
 * <p>响应锚定到区间内<b>最新</b>的统计日（见 {@code AdsMapper.selectDistribution}）：
 * 窗口口径本身就是一个跨日快照，按天返回 N 份会被误读成趋势。实际用的统计日在每行的
 * {@code dt} 里，前端显示它。
 */
@RestController
@RequestMapping("/api/analytics/distribution")
@RequiredArgsConstructor
public class DistributionController {

    private final AdsQueryService service;

    /**
     * @param subject   分析主体：user / order / event
     * @param dimension 维度：active_days / event_cnt / amount / active_hour / device_type / city / …
     * @param window    窗口天数，默认 30（"上个月内…"这类问题的口径）
     */
    @GetMapping
    public ApiResponse<List<DistributionBucket>> distribution(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(defaultValue = "user") String subject,
            @RequestParam String dimension,
            @RequestParam(name = "window", required = false) Integer window,
            @RequestParam(required = false) Integer windowDays) {
        QueryWindow w = service.window(from, to);
        int days = windowDays != null ? windowDays : (window != null ? window : 30);
        if (days < 1 || days > 365) {
            throw new IllegalArgumentException("窗口天数要在 1..365 之间，收到 " + days);
        }
        return ApiResponse.ok(service.distribution(w.from(), w.to(), days, subject, dimension));
    }

    /**
     * 可选的 (主体, 维度) 清单 + 各维度可用的窗口，一次给全。
     *
     * <p>合成一个接口是因为前端渲染这个下拉需要全部三样东西，分三次请求就会出现
     * "维度列表到了、窗口还没到"的中间态，页面得为它写一套加载态。
     */
    @GetMapping("/dimensions")
    public ApiResponse<List<DimensionMeta>> dimensions(
            @RequestParam(required = false) String subject) {
        return ApiResponse.ok(service.dimensions(subject));
    }

    @GetMapping("/windows")
    public ApiResponse<List<Integer>> windows() {
        return ApiResponse.ok(service.distributionWindows());
    }
}
