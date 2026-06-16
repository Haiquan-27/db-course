package com.db.course.crowd.service;

import com.db.course.common.dto.RecommendationVO;

import java.util.List;

/**
 * Service interface for ALS-based restaurant recommendations.
 * <p>
 * Implementations are switched via @Profile:
 * <ul>
 *   <li>{@code @Profile("hbase")} — HBase Get by reversed(userId) row key</li>
 *   <li>{@code @Profile("mysql")} — MySQL paginated query via JdbcTemplate</li>
 * </ul>
 */
public interface RecQueryService {

    /**
     * Get personalized restaurant recommendations for a user.
     *
     * @param userId   the target user ID
     * @param limit    maximum number of recommendations to return
     * @param city     optional city filter (may be null or empty)
     * @param mealTime optional meal time filter (may be null or empty)
     * @return list of ranked restaurant recommendations
     */
    List<RecommendationVO> getRecommendations(String userId, int limit, String city, String mealTime);

    /** Get the backend name for benchmarking/metrics. */
    String getBackendName();
}
