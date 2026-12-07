package com.db.course.analytics.controller;

import com.db.course.analytics.model.FunnelStep;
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
 * 漏斗分析：注册 → 登录 → 浏览 → 下单 → 支付，每一步流失多少。
 *
 * <p>返回的 {@code users} 沿 {@code stepNo} 单调不增，可以直接画漏斗。
 * 单调性由 ADS 侧的链式交集保证（{@code S_k = S_{k-1} ∩ T_k}），不是这里用 MIN 拼的 ——
 * 明细层里只有"这一天做过什么"，单独看某一步的人数会大于上一步。
 */
@RestController
@RequestMapping("/api/analytics/funnel")
@RequiredArgsConstructor
public class FunnelController {

    private final AdsQueryService service;

    /**
     * @param window     统计窗口天数，默认 1（当日）；7 / 30 表示滚动窗口
     * @param windowDays 同 window 的别名，两个都给时以 windowDays 为准
     */
    @GetMapping
    public ApiResponse<List<FunnelStep>> funnel(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(required = false) Integer window,
            @RequestParam(required = false) Integer windowDays) {
        QueryWindow w = service.window(from, to);
        int days = windowDays != null ? windowDays : (window != null ? window : 1);
        if (days < 1 || days > 365) {
            throw new IllegalArgumentException("窗口天数要在 1..365 之间，收到 " + days);
        }
        return ApiResponse.ok(service.funnel(w.from(), w.to(), days));
    }

    /** 库里实际存在的窗口口径（1 / 7 / 30），供前端填选择器。 */
    @GetMapping("/windows")
    public ApiResponse<List<Integer>> windows() {
        return ApiResponse.ok(service.funnelWindows());
    }
}
