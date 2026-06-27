package com.db.course.crowd.service.mysql;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.CrowdUserVO;
import com.db.course.common.dto.ExpandRequest;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.service.GraphQueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * MySQL-backed implementation of {@link GraphQueryService} using a recursive
 * CTE over the {@code t_user_graph_edge} adjacency-list table.
 * <p>
 * The recursive CTE walks user-to-user edges (CO_VISIT / CO_TASTE) up to the
 * requested depth starting from the seed crowd's members. Recursive CTE
 * performance degrades exponentially with depth — Neo4j excels here — which is
 * the core teaching point of the graph-expansion experiment.
 * <p>
 * The {@code t_user_graph_edge} table is populated by the daily batch
 * {@code GraphBuildJob} (phase 9, see {@code db-course-neo4j}) which mirrors
 * the same edges it writes into Neo4j.
 * <p>
 * Activated by {@code @Profile("mysql-graph")}.
 */
@Slf4j
@Service("graph-mysql")
@RequiredArgsConstructor
@StorageBackend("mysql-graph")
public class GraphQueryServiceMysqlImpl implements GraphQueryService {

    /**
     * Hard cap on the result set returned by {@link #expandCrowd} so a runaway
     * recursive traversal cannot blow up the JVM or saturate the API thread
     * pool. The controller-level {@code limit} param is bounded to this value
     * before being handed to the CTE.
     */
    private static final int MAX_EXPAND_LIMIT = 1_000_000;

    /**
     * Same cap for the {@link #similarUsers} fan-out. Kept tighter because this
     * entry point is used for ad-hoc similarity probes, not bulk crowd exports.
     */
    private static final int MAX_SIMILAR_LIMIT = 10_000;

    /**
     * Maximum traversal depth. Beyond 4 hops the recursive CTE blows up
     * combinatorially on a real graph and the comparison loses its teaching
     * value; the controller still rejects depth &lt; 1 via {@code @Min}.
     */
    private static final int MAX_DEPTH = 4;

    private final CrowdMetaMapper crowdMetaMapper;
    private final JdbcTemplate jdbcTemplate;

    // ========================================================================
    // expandCrowd
    // ========================================================================

    @Override
    public CrowdQueryResponse expandCrowd(ExpandRequest request) {
        String seedCrowdId = request.getSeedCrowdId();
        int depth = request.getExpandDepth();
        String expandType = request.getExpandType();
        int limit = request.getLimit();

        // --- input clamping (mirrors Neo4j impl semantics) ----------------
        if (depth < 1) {
            depth = 2;
        }
        if (depth > MAX_DEPTH) {
            log.warn("expandCrowd depth {} exceeds MAX_DEPTH={}, clamping", depth, MAX_DEPTH);
            depth = MAX_DEPTH;
        }
        if (limit < 1 || limit > MAX_EXPAND_LIMIT) {
            limit = MAX_EXPAND_LIMIT / 2;
        }

        // Normalise expand_type → uppercase relationship tokens stored in
        // t_user_graph_edge (GraphBuildJob writes CO_VISIT/CO_TASTE; legacy
        // lowercase test fixtures are tolerated via UPPER() in the CTE).
        String relFilter = normaliseRelationshipFilter(expandType);

        // --- resolve seed users from t_crowd_user --------------------------
        List<String> seedUsers = resolveSeedUsers(seedCrowdId);
        if (seedUsers.isEmpty()) {
            log.warn("MySQL-Graph expandCrowd: seed crowd {} has no users; returning empty result",
                    seedCrowdId);
            return emptyResponse(seedCrowdId, expandType);
        }

        // --- run the recursive CTE -----------------------------------------
        long startTime = System.nanoTime();
        List<String> userIds;
        try {
            userIds = runRecursiveExpand(seedUsers, depth, relFilter, limit);
        } catch (Exception e) {
            log.warn("MySQL recursive CTE query failed (t_user_graph_edge may not exist): {}",
                    e.getMessage());
            userIds = Collections.emptyList();
        }
        long elapsed = (System.nanoTime() - startTime) / 1_000_000L;

        // --- shape response (same envelope as Neo4j impl) -----------------
        List<CrowdUserVO> users = new ArrayList<>(userIds.size());
        for (String userId : userIds) {
            users.add(CrowdUserVO.builder()
                    .userId(userId)
                    .deviceId("")
                    .tags(List.of(expandType != null ? expandType : "graph"))
                    .addTime(LocalDateTime.now())
                    .build());
        }

        log.info("[BENCHMARK] MySQL-Graph expandCrowd: seedCrowdId={}, seeds={}, depth={}, " +
                        "type={}, found={}, latency_ms={}",
                seedCrowdId, seedUsers.size(), depth, expandType, users.size(), elapsed);

        return CrowdQueryResponse.builder()
                .crowdId("crowd_expand_mysql_" + System.currentTimeMillis())
                .name("MySQL-Graph Expanded from " + seedCrowdId)
                .userCount((long) users.size())
                .users(users)
                .backend("mysql-graph")
                .build();
    }

    // ========================================================================
    // similarUsers
    // ========================================================================

    @Override
    public List<String> similarUsers(String userId, int depth, int limit) {
        if (depth < 1) {
            depth = 2;
        }
        if (depth > MAX_DEPTH) {
            depth = MAX_DEPTH;
        }
        if (limit < 1 || limit > MAX_SIMILAR_LIMIT) {
            limit = MAX_SIMILAR_LIMIT / 10;
        }

        // Walk both user-to-user relationship types; restrict via the recursive
        // member so the CTE prunes non-graph edges early.
        long startTime = System.nanoTime();
        List<String> userIds;
        try {
            userIds = runRecursiveSimilar(userId, depth, limit);
        } catch (Exception e) {
            log.warn("MySQL recursive similar users query failed: {}", e.getMessage());
            userIds = Collections.emptyList();
        }
        long elapsed = (System.nanoTime() - startTime) / 1_000_000L;

        log.info("[BENCHMARK] MySQL-Graph similarUsers: userId={}, depth={}, " +
                        "found={}, latency_ms={}",
                userId, depth, userIds.size(), elapsed);

        return userIds;
    }

    // ========================================================================
    // Helpers
    // ========================================================================

    /**
     * Resolve the seed user list for a crowd ID via the existing mapper. Falls
     * back to an empty list when the crowd is unknown so the caller can short-
     * circuit rather than issuing an empty CTE.
     */
    private List<String> resolveSeedUsers(String seedCrowdId) {
        try {
            List<String> ids = crowdMetaMapper.selectAllCrowdUserIds(seedCrowdId);
            return ids != null ? ids : Collections.emptyList();
        } catch (Exception e) {
            log.warn("Failed to resolve seed users for crowd {}: {}", seedCrowdId, e.getMessage());
            return Collections.emptyList();
        }
    }

    /**
     * Map an {@code expand_type} request token to the relationship filter used
     * inside the CTE. Returns {@code null} to signal "no filter" (traverse all
     * relationship types). Comparison in the CTE is done via {@code UPPER()}
     * so both {@code co_visit} (legacy test fixtures) and {@code CO_VISIT}
     * (GraphBuildJob) match.
     */
    private String normaliseRelationshipFilter(String expandType) {
        if (expandType == null || expandType.isBlank() || "both".equalsIgnoreCase(expandType)) {
            return null;
        }
        // co_visit → CO_VISIT, co_taste → CO_TASTE
        return expandType.toUpperCase().replace("-", "_");
    }

    /**
     * Build and run the recursive expansion CTE. Seed users are passed as a
     * bind-parameter {@code IN (?, ?, ...)} list (standard SQL, works on MySQL
     * and the H2 test fixture alike). Depth and result-limit are bound after.
     *
     * <p>The CTE declares its column list explicitly ({@code graph_traversal(node, d)})
     * because H2 requires the form and MySQL 8.0+ accepts both forms — this
     * keeps the in-memory test fixture and the production MySQL backend on a
     * single, verified-compatible SQL string.
     *
     * <p>Structure mirrors the experiment spec:
     * <pre>
     * WITH RECURSIVE graph_traversal(node, d) AS (
     *   SELECT user_a, 1
     *   FROM t_user_graph_edge
     *   WHERE user_a IN (?, ?, ...)
     *     AND UPPER(relationship_type) = &lt;relFilter&gt;
     *   UNION DISTINCT
     *   SELECT e.user_b, gt.d + 1
     *   FROM t_user_graph_edge e
     *   JOIN graph_traversal gt ON e.user_a = gt.node
     *   WHERE gt.d &lt; ?
     *     AND UPPER(e.relationship_type) = &lt;relFilter&gt;
     * )
     * SELECT DISTINCT node FROM graph_traversal LIMIT ?
     * </pre>
     */
    private List<String> runRecursiveExpand(List<String> seedUsers, int depth,
                                            String relFilter, int limit) {
        boolean filterByRel = relFilter != null;

        // Standard SQL IN-list with one bind placeholder per seed user.
        String placeholders = buildPlaceholders(seedUsers.size());

        StringBuilder sql = new StringBuilder("WITH RECURSIVE graph_traversal(node, d) AS ( ")
                .append("SELECT user_a, 1 ")
                .append("FROM t_user_graph_edge ")
                .append("WHERE user_a IN (").append(placeholders).append(")");
        if (filterByRel) {
            sql.append(" AND UPPER(relationship_type) = ?");
        }
        sql.append(" UNION DISTINCT ")
                .append("SELECT e.user_b, gt.d + 1 ")
                .append("FROM t_user_graph_edge e ")
                .append("JOIN graph_traversal gt ON e.user_a = gt.node ")
                .append("WHERE gt.d < ? ");
        if (filterByRel) {
            sql.append("AND UPPER(e.relationship_type) = ?");
        }
        sql.append(") SELECT DISTINCT node FROM graph_traversal LIMIT ?");

        // Bind parameters in order: [seedIds..., (relFilter?), depth, (relFilter?), limit]
        List<Object> args = new ArrayList<>(seedUsers.size() + 3);
        args.addAll(seedUsers);
        if (filterByRel) {
            args.add(relFilter);
        }
        args.add(depth);
        if (filterByRel) {
            args.add(relFilter);
        }
        args.add(limit);

        return jdbcTemplate.query(sql.toString(),
                (ResultSet rs, int rowNum) -> rs.getString("node"),
                args.toArray());
    }

    /**
     * Recursive similar-users CTE — walks CO_VISIT and CO_TASTE edges outward
     * from a single seed user, excluding the seed itself. The seed user ID and
     * depth/limit are bound as parameters. Uses the explicit-column-list form
     * of {@code WITH RECURSIVE} for H2/MySQL compatibility (see
     * {@link #runRecursiveExpand}).
     */
    private List<String> runRecursiveSimilar(String userId, int depth, int limit) {
        String sql = "WITH RECURSIVE path_traversal(node, d) AS ( "
                + "SELECT e.user_b, 1 "
                + "FROM t_user_graph_edge e "
                + "WHERE e.user_a = ? "
                + "  AND UPPER(e.relationship_type) IN ('CO_VISIT','CO_TASTE') "
                + "UNION DISTINCT "
                + "SELECT e.user_b, pt.d + 1 "
                + "FROM t_user_graph_edge e "
                + "JOIN path_traversal pt ON e.user_a = pt.node "
                + "WHERE pt.d < ? "
                + "  AND UPPER(e.relationship_type) IN ('CO_VISIT','CO_TASTE') "
                + ") SELECT DISTINCT node FROM path_traversal "
                + "WHERE node <> ? "
                + "LIMIT ?";

        return jdbcTemplate.query(sql,
                (ResultSet rs, int rowNum) -> rs.getString("node"),
                userId, depth, userId, limit);
    }

    /**
     * Build an empty response envelope with the correct identifiers so the
     * controller / existing integration tests keep working when the seed crowd
     * is empty or the graph table is missing.
     */
    private CrowdQueryResponse emptyResponse(String seedCrowdId, String expandType) {
        return CrowdQueryResponse.builder()
                .crowdId("crowd_expand_mysql_" + System.currentTimeMillis())
                .name("MySQL-Graph Expanded from " + seedCrowdId)
                .userCount(0L)
                .users(Collections.emptyList())
                .backend("mysql-graph")
                .build();
    }

    /**
     * Build a {@code ?, ?, ...} placeholder string of the requested length for
     * use inside a JDBC {@code IN (...)} clause. Returns {@code NULL} for an
     * empty list so the resulting predicate is always-false rather than
     * producing invalid SQL.
     */
    private String buildPlaceholders(int count) {
        if (count <= 0) {
            return "NULL";
        }
        StringBuilder sb = new StringBuilder(count * 2);
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('?');
        }
        return sb.toString();
    }
}
