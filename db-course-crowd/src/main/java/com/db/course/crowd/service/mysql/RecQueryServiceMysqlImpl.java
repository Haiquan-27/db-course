package com.db.course.crowd.service.mysql;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.dto.RecommendationVO;
import com.db.course.crowd.service.RecQueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;

/**
 * MySQL-backed implementation of {@link RecQueryService}.
 * <p>
 * Queries the {@code ads_als_rec} table with pagination.
 * Intentionally slower than HBase for teaching comparison.
 * <p>
 * Activated by {@code @Profile("mysql")}.
 */
@Slf4j
@Service("rec-mysql")
@RequiredArgsConstructor
@StorageBackend("mysql")
public class RecQueryServiceMysqlImpl implements RecQueryService {

    private final JdbcTemplate jdbcTemplate;

    private static final DateTimeFormatter DT_FMT = DateTimeFormatter.ofPattern("yyyyMMdd");

    /**
     * Falls back to the most recent available partition if today's
     * is missing (e.g. before the 02:00 DolphinScheduler run, or the
     * Spark job failed for the day).
     */
    private static final String QUERY_LATEST_DT =
            "SELECT MAX(dt) AS latest_dt FROM ads_als_rec";

    private static final String QUERY =
            "SELECT user_id, restaurant_id, predicted_rating, rank, data_source, "
                    + "model_version, rec_gen_date "
                    + "FROM ads_als_rec "
                    + "WHERE user_id = ? AND dt = ? "
                    + "ORDER BY rank "
                    + "LIMIT ?";

    @Override
    public List<RecommendationVO> getRecommendations(
            String userId, int limit, String city, String mealTime) {
        if (limit < 1) {
            limit = 10;
        }

        String dt = resolveLatestDt();

        long startTime = System.nanoTime();
        List<RecommendationVO> results;
        if (dt == null) {
            results = java.util.Collections.emptyList();
        } else {
            results = jdbcTemplate.query(
                    QUERY,
                    (rs, rowNum) -> RecommendationVO.builder()
                            .userId(rs.getString("user_id"))
                            .restaurantId(rs.getString("restaurant_id"))
                            .predictedRating(rs.getDouble("predicted_rating"))
                            .rank(rs.getInt("rank"))
                            .dataSource(rs.getString("data_source"))
                            .modelVersion(rs.getString("model_version"))
                            .recGenDate(rs.getString("rec_gen_date"))
                            .build(),
                    userId, dt, limit);
        }
        long elapsed = (System.nanoTime() - startTime) / 1_000_000L;

        log.info("[BENCHMARK] MySQL ALS rec query: userId={}, dt={}, limit={}, returned={}, latency_ms={}",
                userId, dt, limit, results.size(), elapsed);

        return results;
    }

    /**
     * Resolve the dt partition to read. Prefers today; if today's partition
     * is absent (e.g. between 00:00 and the 02:00 DolphinScheduler run, or
     * the Spark job failed), falls back to the most recent available dt
     * so we serve stale-but-present recommendations instead of an empty list.
     */
    private String resolveLatestDt() {
        String today = LocalDate.now().format(DT_FMT);
        try {
            Integer todayCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM ads_als_rec WHERE dt = ?",
                    Integer.class, today);
            if (todayCount != null && todayCount > 0) {
                return today;
            }
            return jdbcTemplate.queryForObject(QUERY_LATEST_DT, String.class);
        } catch (Exception e) {
            log.warn("Failed to resolve latest dt for ads_als_rec, falling back to today: {}", e.getMessage());
            return today;
        }
    }

    @Override
    public String getBackendName() {
        return "mysql-als";
    }
}
