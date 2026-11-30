package com.db.course.analytics.controller;

import com.db.course.analytics.model.EventDaily;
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
 * 事件分析：针对某个事件做统计分析 —— "今天登录的用户有多少""今天购买的用户有多少"。
 *
 * <p>{@code login} 不在数据集原始的 10 种 {@code event_name} 里，是 DWD 层派生的事件：
 * 每个"当天有会话"的 {@code (user_id, dt)} 派生一条（见 {@code DwdBuildJob}），所以
 * {@code event_name=login} 的 uv 与 {@code /api/analytics/overview} 的 {@code dau} 等价。
 * 同理 {@code order} 由 {@code dwd_order} 派生 —— 事件分析里一共 12 类事件。
 */
@RestController
@RequestMapping("/api/analytics/events")
@RequiredArgsConstructor
public class EventAnalysisController {

    private final AdsQueryService service;

    /**
     * {@code dt × event_name} 的指标：PV、去重用户、去重设备、会话、人均事件数。
     *
     * @param eventName 可选；不传返回全部事件（前端按 event_name 拆成多条曲线）
     */
    @GetMapping("/daily")
    public ApiResponse<List<EventDaily>> daily(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(required = false) String eventName) {
        QueryWindow w = QueryWindow.of(from, to);
        return ApiResponse.ok(service.eventDaily(w.from(), w.to(), eventName));
    }

    /**
     * 可选的事件名清单，供前端填选择器。
     *
     * <p>不让前端硬编码这 8 个名字：数据集换了、口径变了，前端下拉里会留着一个
     * 后端永远算不出来的选项，点下去就是一张空图 —— 而空图和"这个事件今天真的没人触发"
     * 长得一模一样。
     */
    @GetMapping("/names")
    public ApiResponse<List<String>> names(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to) {
        QueryWindow w = QueryWindow.of(from, to);
        return ApiResponse.ok(service.eventNames(w.from(), w.to()));
    }
}
