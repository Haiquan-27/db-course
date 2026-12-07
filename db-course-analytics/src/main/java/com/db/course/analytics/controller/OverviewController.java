package com.db.course.analytics.controller;

import com.db.course.analytics.model.OnlineDevicePoint;
import com.db.course.analytics.model.OverviewDaily;
import com.db.course.analytics.service.AdsQueryService;
import com.db.course.analytics.support.QueryWindow;
import com.db.course.common.dto.ApiResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * 总览：平台级指标的日趋势 + 首页指标卡。
 */
@RestController
@RequestMapping("/api/analytics/overview")
@RequiredArgsConstructor
public class OverviewController {

    private final AdsQueryService service;

    /**
     * 每日的平台级指标（PV、DAU、新增、订单、支付、GMV…），一天一行。
     *
     * @param from 起始日 yyyy-MM-dd（UTC），缺省 = to 往前 30 天
     * @param to   结束日 yyyy-MM-dd（UTC），缺省 = 昨天（T+1）
     */
    @GetMapping
    public ApiResponse<List<OverviewDaily>> overview(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to) {
        QueryWindow w = service.window(from, to);
        return ApiResponse.ok(service.overview(w.from(), w.to()));
    }

    /**
     * 首页：最新一天的 T+1 指标 + 实时层（Flink 直写）的当前状态，一次返回。
     *
     * <p>两块并排放是有意的 —— "截至昨日"和"此刻"的区别只有摆在一起才看得出来。
     * 实时部分没数据时是 {@code available=false} 而不是报错（见 AdsQueryService）。
     */
    @GetMapping("/home")
    public ApiResponse<Map<String, Object>> home() {
        return ApiResponse.ok(service.home());
    }

    /**
     * 在线设备曲线的分钟点（Flink 分钟窗口精确去重 → MySQL t_rt_online_devices）。
     *
     * <p>不缓存：这是页面上唯一一个"正在变"的数字，缓存它等于把它变成"几分钟前的数字"。
     * 每个点是一个事件分钟内的去重设备数，是精确值；它是设备口径不是人（匿名会话也有 device_id）。
     */
    @GetMapping("/online")
    public ApiResponse<List<OnlineDevicePoint>> online() {
        return ApiResponse.ok(service.onlineDevices());
    }
}
