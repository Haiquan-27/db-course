package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.dining.service.HeatmapService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;

/**
 * Heatmap and track analytics API.
 * Provides aggregated click coordinate data for heatmap visualization
 * and page-level statistics for the crowd admin dashboard.
 */
@RestController
@RequestMapping("/api/v1/track")
@RequiredArgsConstructor
public class HeatmapController {

    private final HeatmapService heatmapService;

    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    /**
     * Get aggregated heatmap data for a page.
     *
     * @param pageUrl   filter by page URL (optional)
     * @param date      single date in yyyy-MM-dd (defaults to today)
     * @param startDate start date range (overrides date param)
     * @param endDate   end date range (exclusive)
     * @return heatmap grid data, element ranking, and individual points
     */
    @GetMapping("/heatmap")
    public ApiResponse<Map<String, Object>> getHeatmap(
            @RequestParam(required = false) String pageUrl,
            @RequestParam(required = false) String date,
            @RequestParam(required = false) String startDate,
            @RequestParam(required = false) String endDate) {

        String[] range = resolveDateRange(date, startDate, endDate);
        Map<String, Object> data = heatmapService.getHeatmapData(pageUrl, range[0], range[1]);
        return ApiResponse.ok(data);
    }

    /**
     * Get overview statistics (PV, UV, clicks, avg duration by event type).
     */
    @GetMapping("/stats/overview")
    public ApiResponse<Map<String, Object>> getOverviewStats(
            @RequestParam(required = false) String date,
            @RequestParam(required = false) String startDate,
            @RequestParam(required = false) String endDate) {

        String[] range = resolveDateRange(date, startDate, endDate);
        Map<String, Object> stats = heatmapService.getOverviewStats(range[0], range[1]);
        return ApiResponse.ok(stats);
    }

    /**
     * Get page-level statistics ranked by total events.
     */
    @GetMapping("/stats/pages")
    public ApiResponse<List<Map<String, Object>>> getPageStats(
            @RequestParam(required = false) String date,
            @RequestParam(required = false) String startDate,
            @RequestParam(required = false) String endDate) {

        String[] range = resolveDateRange(date, startDate, endDate);
        List<Map<String, Object>> stats = heatmapService.getPageStats(range[0], range[1]);
        return ApiResponse.ok(stats);
    }

    /**
     * Get distinct page URLs that have click events.
     */
    @GetMapping("/stats/pages/urls")
    public ApiResponse<List<String>> getPageUrls(
            @RequestParam(required = false) String date,
            @RequestParam(required = false) String startDate,
            @RequestParam(required = false) String endDate) {

        String[] range = resolveDateRange(date, startDate, endDate);
        List<String> urls = heatmapService.getPageUrls(range[0], range[1]);
        return ApiResponse.ok(urls);
    }

    /**
     * Resolve date range from flexible params.
     * If startDate/endDate provided, use them. Otherwise use date (or today) as single-day range.
     */
    private String[] resolveDateRange(String date, String startDate, String endDate) {
        if (startDate != null && endDate != null) {
            return new String[]{startDate, endDate};
        }
        String d = (date != null && !date.isEmpty()) ? date : LocalDate.now().format(DATE_FMT);
        String nextDay = LocalDate.parse(d, DATE_FMT).plusDays(1).format(DATE_FMT);
        return new String[]{d, nextDay};
    }
}
