package com.db.course.crowd.service.neo4j;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.CrowdUserVO;
import com.db.course.common.dto.ExpandRequest;
import com.db.course.crowd.service.GraphQueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.Transaction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Neo4j-backed implementation of {@link GraphQueryService}.
 * <p>
 * Uses the Neo4j Java Driver (5.x) to execute Cypher queries for graph traversal.
 * Native graph databases excel at variable-length path traversals -- Neo4j performs
 * these in milliseconds even at depth 4+, whereas MySQL recursive CTEs degrade
 * exponentially. This is the core teaching point for the graph expansion experiment.
 * <p>
 * Activated by {@code @Profile("neo4j")}.
 */
@Slf4j
@Service("graph-neo4j")
@RequiredArgsConstructor
@StorageBackend("neo4j")
public class GraphQueryServiceNeo4jImpl implements GraphQueryService {

    private final Driver neo4jDriver;

    @Value("${neo4j.database:neo4j}")
    private String database;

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

        String relationshipPattern = buildRelationshipPattern(expandType);

        // Cypher: find users in seed crowd, then traverse to similar users.
        // depth & limit are INLINED via String.format — Neo4j does NOT accept
        // parameters in a variable-length relationship range (*1..$depth) nor in
        // LIMIT ($limit), which throws a Cypher syntax error. seedCrowdId stays a
        // real parameter (property value) to avoid injection.
        String cypher = String.format(
                "MATCH (seed:User)-[:IN_CROWD]->(:Crowd {crowd_id: $seedCrowdId}) " +
                "MATCH (seed)-[r:%s*1..%d]-(similar:User) " +
                "RETURN DISTINCT similar.user_id AS user_id, similar.device_id AS device_id " +
                "LIMIT %d",
                relationshipPattern, depth, limit);

        List<CrowdUserVO> users = new ArrayList<>();

        try (Session session = neo4jDriver.session(
                org.neo4j.driver.SessionConfig.builder()
                        .withDatabase(database)
                        .build())) {
            try (Transaction tx = session.beginTransaction()) {
                Result result = tx.run(cypher,
                        org.neo4j.driver.Values.parameters(
                                "seedCrowdId", seedCrowdId));

                while (result.hasNext()) {
                    Record record = result.next();
                    String userId = record.get("user_id").asString();
                    String deviceId = record.get("device_id").asString("");

                    users.add(CrowdUserVO.builder()
                            .userId(userId)
                            .deviceId(deviceId)
                            .tags(List.of(expandType))
                            .addTime(LocalDateTime.now())
                            .build());
                }
                tx.commit();
            }
        } catch (Exception e) {
            log.error("Neo4j expandCrowd failed: {}", e.getMessage(), e);
            throw new RuntimeException("Neo4j graph expansion failed: " + e.getMessage(), e);
        }

        log.info("Neo4j expandCrowd: seedCrowdId={}, depth={}, type={}, found={}",
                seedCrowdId, depth, expandType, users.size());

        return CrowdQueryResponse.builder()
                .crowdId("crowd_expand_" + expandType + "_" + System.currentTimeMillis())
                .name("Expanded from " + seedCrowdId)
                .userCount((long) users.size())
                .users(users)
                .backend("neo4j")
                .build();
    }

    @Override
    public List<String> similarUsers(String userId, int depth, int limit) {
        if (depth < 1) {
            depth = 2;
        }
        if (depth > 5) {
            depth = 5;
        }
        if (limit < 1 || limit > 10000) {
            limit = 1000;
        }

        // Variable-length path traversal to find similar users via co-visit or co-taste relationships.
        // Cypher forbids parameters in the relationship range quantifier — `*1..N` requires a literal
        // int (Neo4j 5 throws "Parameter maps cannot be used in MATCH patterns"). depth is validated
        // and bounded above, so it is safe to interpolate as a literal here.
        String cypher =
                "MATCH (u:User {user_id: $userId}) " +
                "MATCH (u)-[:CO_VISIT|CO_TASTE*1.." + depth + "]-(similar:User) " +
                "WHERE similar.user_id <> $userId " +
                "RETURN DISTINCT similar.user_id AS user_id " +
                "LIMIT $limit";

        List<String> similarUserIds = new ArrayList<>();

        try (Session session = neo4jDriver.session(
                org.neo4j.driver.SessionConfig.builder()
                        .withDatabase(database)
                        .build())) {
            try (Transaction tx = session.beginTransaction()) {
                Result result = tx.run(cypher,
                        org.neo4j.driver.Values.parameters(
                                "userId", userId,
                                "limit", limit));

                while (result.hasNext()) {
                    Record record = result.next();
                    similarUserIds.add(record.get("user_id").asString());
                }
                tx.commit();
            }
        }

        log.info("Neo4j similarUsers: userId={}, depth={}, found={}",
                userId, depth, similarUserIds.size());

        return similarUserIds;
    }

    /**
     * Build the relationship pattern string based on expansion type.
     */
    private String buildRelationshipPattern(String expandType) {
        if ("co_visit".equalsIgnoreCase(expandType)) {
            return "CO_VISIT";
        } else if ("co_taste".equalsIgnoreCase(expandType)) {
            return "CO_TASTE";
        } else {
            // "both" or default: traverse both relationship types
            return "CO_VISIT|CO_TASTE";
        }
    }
}
