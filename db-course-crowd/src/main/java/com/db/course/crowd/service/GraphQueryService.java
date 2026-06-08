package com.db.course.crowd.service;

import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.ExpandRequest;

import java.util.List;

/**
 * Service interface for graph-based crowd expansion and similarity queries.
 * <p>
 * Implementations are switched via @Profile:
 * <ul>
 *   <li>{@code @Profile("neo4j")} — Cypher MATCH with variable-length path traversal</li>
 *   <li>{@code @Profile("mysql-graph")} — MySQL WITH RECURSIVE CTE (comparison baseline)</li>
 * </ul>
 */
public interface GraphQueryService {

    /**
     * Expand a seed crowd by traversing graph relationships up to specified depth.
     *
     * @param request expansion parameters (seed crowd ID, depth, type, limit)
     * @return expanded crowd with users discovered through graph traversal
     */
    CrowdQueryResponse expandCrowd(ExpandRequest request);

    /**
     * Find similar users starting from a seed user via graph traversal.
     *
     * @param userId seed user ID
     * @param depth  maximum traversal depth
     * @param limit  maximum number of results
     * @return list of similar user IDs
     */
    List<String> similarUsers(String userId, int depth, int limit);
}
