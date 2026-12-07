package com.db.course.analytics.controller;

import com.db.course.analytics.service.AdsQueryService;
import com.db.course.analytics.service.AnalyticsCacheService;
import com.db.course.analytics.service.SparkQueryService;
import com.db.course.analytics.support.QueryWindow;
import com.db.course.common.dto.ApiResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 元数据：一次把前端要填的所有选择器给全。
 *
 * <p>为什么值得单独开一个接口：7 个页面各自的下拉（事件名、漏斗窗口、分布维度、榜单、
 * 留存的第 N 日）都来自同一批 ADS 元数据表，分 6 次请求拿的话，首屏会有 6 个各自独立
 * 的加载态，而且每个页面都要自己处理"其中一个没到"的中间态。合成一次，前端启动时拉一次
 * 就够了 —— 这些清单一天也不会变几次，缓存住即可。
 *
 * <p>顺带把"Spark 路径通不通"也报出来：前端据此决定要不要渲染点查面板，
 * 而不是让用户点下去等 60 秒超时。
 */
@RestController
@RequestMapping("/api/analytics/meta")
@RequiredArgsConstructor
public class MetaController {

    private final AdsQueryService adsQueryService;
    private final SparkQueryService sparkQueryService;
    private final AnalyticsCacheService cacheService;

    @GetMapping
    public ApiResponse<Map<String, Object>> meta(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to) {
        QueryWindow w = adsQueryService.window(from, to);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("window", Map.of("from", w.from(), "to", w.to(), "days", w.days()));
        // 最新一天有数据的 dt：顶栏"数据截至"读它，而不是窗口的结束日。
        out.put("dataThrough", adsQueryService.dataThrough());
        out.put("eventNames", adsQueryService.eventNames(w.from(), w.to()));
        out.put("funnelWindows", adsQueryService.funnelWindows());
        out.put("dimensions", adsQueryService.dimensions(null));
        out.put("distributionWindows", adsQueryService.distributionWindows());
        out.put("boards", adsQueryService.boards());
        out.put("retentionDays", adsQueryService.retentionDays());
        // 这两项不是数据，是"这台机器现在能不能用"—— 前端据此决定要不要显示点查面板。
        // configured 只代表 URL 非空；available 是真探了一次 TCP（结果缓存 30s）。
        out.put("sparkConfigured", sparkQueryService.isConfigured());
        out.put("sparkAvailable", sparkQueryService.isAvailable());
        out.put("cache", cacheService.status());
        return ApiResponse.ok(out);
    }
}
