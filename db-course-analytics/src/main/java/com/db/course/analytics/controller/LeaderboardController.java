package com.db.course.analytics.controller;

import com.db.course.analytics.model.BoardMeta;
import com.db.course.analytics.service.AdsQueryService;
import com.db.course.common.dto.ApiResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;

/**
 * 排行榜：按指标值对维度项排名，展示 Top N 榜单、名次和名次变化。
 *
 * <p>典型问题："上周的大 R 用户都是谁？"
 * ⇒ {@code board=user_amount, period=week}。
 */
@RestController
@RequestMapping("/api/analytics/leaderboard")
@RequiredArgsConstructor
public class LeaderboardController {

    private final AdsQueryService service;

    /**
     * @param period day / week / month；week 的 dt 是那一周的<b>周一</b>，month 是 1 号
     * @param dt     期次日期；不传取该榜单最新一期（服务端算好在响应里回显）
     * @param topN   取前几名，1..500，默认 20
     */
    @GetMapping
    public ApiResponse<Map<String, Object>> leaderboard(
            @RequestParam(defaultValue = "user_amount") String board,
            @RequestParam(defaultValue = "week") String period,
            @RequestParam(required = false) String dt,
            @RequestParam(defaultValue = "20") int topN) {
        return ApiResponse.ok(service.leaderboard(parseDt(dt), period, board, topN));
    }

    /** 可选榜单清单（含指标单位、"越大越靠前"标志），供前端填选择器。 */
    @GetMapping("/boards")
    public ApiResponse<List<BoardMeta>> boards() {
        return ApiResponse.ok(service.boards());
    }

    private static LocalDate parseDt(String dt) {
        if (dt == null || dt.isBlank()) {
            return null;
        }
        try {
            return LocalDate.parse(dt.trim());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("dt='" + dt + "' 不是合法日期，需要 yyyy-MM-dd");
        }
    }
}
