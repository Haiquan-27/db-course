package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.RecommendationVO;
import com.db.course.crowd.service.RecQueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * Controller for ALS-based personalized restaurant recommendations.
 * <p>
 * Endpoints:
 * <ul>
 *   <li>GET /api/rec/{userId} — Personalized recommendations</li>
 *   <li>GET /api/rec/hot — Popularity fallback</li>
 * </ul>
 * <p>
 * Uses {@link ObjectProvider} so the ApplicationContext can still start when no
 * RecQueryService implementation matches the active profile (e.g. during tests
 * that activate only graph/ad-related profiles).
 */
@Slf4j
@RestController
@RequestMapping("/api/rec")
@RequiredArgsConstructor
public class RecommendController {

    private final ObjectProvider<RecQueryService> recQueryServiceProvider;

    @GetMapping("/{userId}")
    public ApiResponse<List<RecommendationVO>> getRecommendations(
            @PathVariable String userId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String mealTime) {
        RecQueryService service = recQueryServiceProvider.getIfAvailable();
        if (service == null) {
            log.warn("No RecQueryService implementation available for active profiles — "
                    + "activate 'hbase' or 'mysql' profile to enable /api/rec");
            return ApiResponse.fail("Recommendation service not configured");
        }
        log.info("Getting recommendations for userId={}, limit={}, city={}, mealTime={}",
                userId, limit, city, mealTime);
        List<RecommendationVO> recs = service.getRecommendations(userId, limit, city, mealTime);
        log.info("Returning {} recommendations for userId={}", recs.size(), userId);
        return ApiResponse.ok(recs);
    }

    @GetMapping("/hot")
    public ApiResponse<String> getHotRecommendations() {
        log.info("Popularity fallback requested");
        return ApiResponse.ok(
                "Popularity fallback — use System A /api/v1/restaurants/recommendations without user_id");
    }
}
