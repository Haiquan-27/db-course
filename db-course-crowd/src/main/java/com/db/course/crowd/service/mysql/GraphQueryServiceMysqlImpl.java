package com.db.course.crowd.service.mysql;

import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.CrowdUserVO;
import com.db.course.common.dto.ExpandRequest;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.service.GraphQueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * MySQL-backed implementation of {@link GraphQueryService} using recursive CTEs.
 * <p>
 * Uses MySQL {@code WITH RECURSIVE} for graph traversal. Recursive CTE performance
 * degrades exponentially with depth — Neo4j excels here.
 * This implementation serves as the comparison baseline for the graph traversal experiment.
 * <p>
 * Activated by {@code @Profile("mysql-graph")}.
 */
@Slf4j
@Service("graph-mysql")
@RequiredArgsConstructor
@Profile("mysql-graph")
public class GraphQueryServiceMysqlImpl implements GraphQueryService {

    private final CrowdMetaMapper crowdMetaMapper;

    @Override
    public CrowdQueryResponse expandCrowd(ExpandRequest request) {
        String seedCrowdId = request.getSeedCrowdId();
        int depth = request.getExpandDepth();
        String expandType = request.getExpandType();
        int limit = request.getLimit();

        if (depth < 1) {
            depth = 2;
        }
        if (limit < 1 || limit > 1_000_000) {
            limit = 500_000;
        }

        // In a real MySQL recursive CTE implementation, we would have a
        // t_user_graph_edge table storing (user_a, user_b, relationship_type, weight).
        // The recursive CTE traverses this adjacency list:
        //
        // WITH RECURSIVE graph_traversal AS (
        //   -- Base: find users in the seed crowd
        //   SELECT cu.user_id, 0 AS current_depth
        //   FROM t_crowd_user cu
        //   WHERE cu.crowd_id = #{seedCrowdId}
        //   UNION DISTINCT
        //   -- Recursive: traverse edges
        //   SELECT e.user_b AS user_id, gt.current_depth + 1
        //   FROM graph_traversal gt
        //   JOIN t_user_graph_edge e ON e.user_a = gt.user_id
        //   WHERE gt.current_depth < #{depth}
        //     AND (#{expandType} = 'both' OR e.relationship_type = #{expandType})
        // )
        // SELECT DISTINCT user_id FROM graph_traversal
        // WHERE current_depth > 0
        // LIMIT #{limit}
        //
        // Recursive CTE performance degrades exponentially with depth --
        // Neo4j excels here. This is the teaching point.

        long startTime = System.nanoTime();

        // Attempt to query via mapper
        List<String> userIds = Collections.emptyList();
        try {
            userIds = crowdMetaMapper.recursiveGraphExpand(seedCrowdId, depth, expandType, limit);
        } catch (Exception e) {
            log.warn("MySQL recursive CTE query failed (table may not exist): {}", e.getMessage());
        }

        List<CrowdUserVO> users = new ArrayList<>();
        for (String userId : userIds) {
            users.add(CrowdUserVO.builder()
                    .userId(userId)
                    .deviceId("")
                    .tags(List.of(expandType != null ? expandType : "graph"))
                    .addTime(LocalDateTime.now())
                    .build());
        }

        long elapsed = (System.nanoTime() - startTime) / 1_000_000L;
        log.info("[BENCHMARK] MySQL-Graph expandCrowd: seedCrowdId={}, depth={}, " +
                        "type={}, found={}, latency_ms={}",
                seedCrowdId, depth, expandType, users.size(), elapsed);

        return CrowdQueryResponse.builder()
                .crowdId("crowd_expand_mysql_" + System.currentTimeMillis())
                .name("MySQL-Graph Expanded from " + seedCrowdId)
                .userCount((long) users.size())
                .users(users)
                .backend("mysql-graph")
                .build();
    }

    @Override
    public List<String> similarUsers(String userId, int depth, int limit) {
        if (depth < 1) {
            depth = 2;
        }
        if (limit < 1 || limit > 10000) {
            limit = 1000;
        }

        // WITH RECURSIVE path_traversal AS (
        //   SELECT e.user_b AS user_id, 1 AS current_depth
        //   FROM t_user_graph_edge e
        //   WHERE e.user_a = #{userId}
        //   UNION DISTINCT
        //   SELECT e.user_b, pt.current_depth + 1
        //   FROM path_traversal pt
        //   JOIN t_user_graph_edge e ON e.user_a = pt.user_id
        //   WHERE pt.current_depth < #{depth}
        // )
        // SELECT DISTINCT user_id FROM path_traversal LIMIT #{limit}

        long startTime = System.nanoTime();
        List<String> userIds;
        try {
            userIds = crowdMetaMapper.recursiveSimilarUsers(userId, depth, limit);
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
}
