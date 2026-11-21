package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.ExpandRequest;
import com.db.course.crowd.service.GraphQueryService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * Controller for graph-based crowd expansion and similarity queries.
 * <p>
 * Endpoints:
 * <ul>
 *   <li>POST /api/crowd/graph/expand — Expand a seed crowd through graph relationships</li>
 *   <li>GET /api/crowd/graph/similar/{userId} — Find similar users via graph traversal</li>
 *   <li>POST /api/crowd/graph/expand-batch — Batch expansion for multiple crowd IDs</li>
 * </ul>
 */
@Slf4j
@RestController
@RequestMapping("/api/crowd/graph")
@RequiredArgsConstructor
public class GraphController {

    private final GraphQueryService graphQueryService;

    /**
     * Expand a seed crowd packet by traversing graph relationships.
     * Uses Neo4j (or MySQL recursive CTE depending on active @Profile).
     *
     * @param request expansion parameters
     * @return expanded crowd with discovered users
     */
    @PostMapping("/expand")
    public ApiResponse<CrowdQueryResponse> expandCrowd(@Valid @RequestBody ExpandRequest request) {
        log.info("Graph expand request: seedCrowdId={}, depth={}, type={}, limit={}",
                request.getSeedCrowdId(), request.getExpandDepth(),
                request.getExpandType(), request.getLimit());

        CrowdQueryResponse response = graphQueryService.expandCrowd(request);
        return ApiResponse.ok(response);
    }

    /**
     * Find similar users to a given seed user through graph traversal.
     *
     * @param userId the seed user ID
     * @param depth  traversal depth (default 2)
     * @param limit  max results (default 100)
     * @return list of similar user IDs
     */
    @GetMapping("/similar/{userId}")
    public ApiResponse<List<String>> similarUsers(
            @PathVariable String userId,
            @RequestParam(defaultValue = "2") int depth,
            @RequestParam(defaultValue = "100") int limit) {

        log.info("Similar users request: userId={}, depth={}, limit={}", userId, depth, limit);
        List<String> similar = graphQueryService.similarUsers(userId, depth, limit);
        return ApiResponse.ok(similar);
    }

    /**
     * Batch expand multiple crowd IDs. This endpoint is called by the batch pipeline
     * after the daily batch computation completes (see spec section 8.2).
     *
     * @param request map containing list of crowd_ids and depth
     * @return summary of expansion results
     */
    @PostMapping("/expand-batch")
    public ApiResponse<Map<String, Object>> expandBatch(@RequestBody Map<String, Object> request) {
        @SuppressWarnings("unchecked")
        List<String> crowdIds = (List<String>) request.get("crowd_ids");
        int depth = request.containsKey("depth") ? (int) request.get("depth") : 2;

        if (crowdIds == null || crowdIds.isEmpty()) {
            return ApiResponse.fail("crowd_ids list is required");
        }

        int totalExpanded = 0;
        for (String crowdId : crowdIds) {
            try {
                ExpandRequest expandRequest = new ExpandRequest();
                expandRequest.setSeedCrowdId(crowdId);
                expandRequest.setExpandDepth(depth);
                expandRequest.setExpandType("both");
                expandRequest.setLimit(500_000);

                CrowdQueryResponse response = graphQueryService.expandCrowd(expandRequest);
                totalExpanded += response.getUserCount() != null ? response.getUserCount() : 0;

                log.info("Batch expand: crowdId={}, expandedUsers={}", crowdId, response.getUserCount());
            } catch (Exception e) {
                log.error("Batch expand failed for crowdId={}: {}", crowdId, e.getMessage());
            }
        }

        java.util.HashMap<String, Object> result = new java.util.HashMap<>();
        result.put("processed_crowds", crowdIds.size());
        result.put("total_expanded_users", totalExpanded);
        result.put("depth", depth);

        return ApiResponse.ok(result);
    }
}
