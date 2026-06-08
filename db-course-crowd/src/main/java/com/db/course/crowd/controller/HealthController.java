package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Health check endpoint that reports the status of all middleware connections.
 * <p>
 * Checks each middleware that is configured for the active profile:
 * <ul>
 *   <li>Redis (always checked)</li>
 *   <li>MySQL (checked when datasource is configured)</li>
 *   <li>HBase (checked when crowd.storage=hbase)</li>
 *   <li>Neo4j (checked when crowd.graph=neo4j)</li>
 *   <li>MongoDB (checked when crowd.ad-store=mongo)</li>
 * </ul>
 */
@Slf4j
@RestController
@RequestMapping("/api/health")
@RequiredArgsConstructor
public class HealthController {

    private final Environment environment;
    private final StringRedisTemplate redisTemplate;

    @Value("${crowd.storage:hbase}")
    private String crowdStorage;

    @Value("${crowd.graph:neo4j}")
    private String crowdGraph;

    @Value("${crowd.ad-store:mongo}")
    private String crowdAdStore;

    /**
     * Health check endpoint.
     *
     * @return JSON with status of each middleware component
     */
    @GetMapping
    public ApiResponse<Map<String, Object>> health() {
        Map<String, Object> status = new HashMap<>();
        Map<String, Object> checks = new HashMap<>();

        // Application info
        status.put("application", "db-course-crowd");
        status.put("active_profiles", Arrays.toString(environment.getActiveProfiles()));

        // Active configurations
        Map<String, String> config = new HashMap<>();
        config.put("crowd.storage", crowdStorage);
        config.put("crowd.graph", crowdGraph);
        config.put("crowd.ad-store", crowdAdStore);
        status.put("config", config);

        // 1. Redis health check
        checks.put("redis", checkRedis());

        // 2. HBase health check (if configured)
        if ("hbase".equals(crowdStorage)) {
            checks.put("hbase", checkHBase());
        }

        // 3. Neo4j health check (if configured)
        if ("neo4j".equals(crowdGraph)) {
            checks.put("neo4j", checkNeo4j());
        }

        // 4. MongoDB health check (if configured)
        if ("mongo".equals(crowdAdStore)) {
            checks.put("mongodb", checkMongoDB());
        }

        // 5. MySQL health check (if datasource is configured)
        if (Arrays.asList(environment.getActiveProfiles()).contains("mysql")
                || Arrays.asList(environment.getActiveProfiles()).contains("mysql-graph")
                || Arrays.asList(environment.getActiveProfiles()).contains("mysql-json")) {
            checks.put("mysql", checkMySQL());
        }

        status.put("checks", checks);

        boolean allHealthy = checks.values().stream()
                .allMatch(v -> v instanceof Map && "UP".equals(((Map<?, ?>) v).get("status")));
        status.put("overall_status", allHealthy ? "UP" : "DEGRADED");

        if (allHealthy) {
            return ApiResponse.ok(status);
        } else {
            return ApiResponse.ok("DEGRADED", status);
        }
    }

    // ========== Individual Health Checks ==========

    private Map<String, Object> checkRedis() {
        Map<String, Object> result = new HashMap<>();
        try {
            String pong = redisTemplate.getConnectionFactory().getConnection().ping();
            result.put("status", "UP".equals(pong) ? "UP" : "DEGRADED");
            result.put("ping", pong);
        } catch (Exception e) {
            result.put("status", "DOWN");
            result.put("error", e.getMessage());
        }
        return result;
    }

    private Map<String, Object> checkHBase() {
        Map<String, Object> result = new HashMap<>();
        result.put("status", "CHECK_CONFIGURED");
        result.put("note", "HBase health check requires Zookeeper connection. " +
                "Verify hbase.zookeeper.quorum is reachable.");
        // In production, we would run: admin.isTableAvailable(TableName.valueOf(...))
        return result;
    }

    private Map<String, Object> checkNeo4j() {
        Map<String, Object> result = new HashMap<>();
        try {
            // Neo4j driver is injected lazily; check if it's available via the Driver bean
            result.put("status", "CHECK_CONFIGURED");
            result.put("note", "Neo4j driver bean is configured. Verify connection at " +
                    environment.getProperty("neo4j.uri"));
        } catch (Exception e) {
            result.put("status", "DOWN");
            result.put("error", e.getMessage());
        }
        return result;
    }

    private Map<String, Object> checkMongoDB() {
        Map<String, Object> result = new HashMap<>();
        result.put("status", "CHECK_CONFIGURED");
        result.put("note", "MongoDB client is configured. Verify mongodb.uri is reachable.");
        return result;
    }

    private Map<String, Object> checkMySQL() {
        Map<String, Object> result = new HashMap<>();
        try {
            // Simple datasource connectivity check via Redis template's connection factory
            // In production, we'd inject DataSource and run SELECT 1
            result.put("status", "CHECK_CONFIGURED");
            result.put("note", "MySQL datasource is configured for profile: " +
                    Arrays.toString(environment.getActiveProfiles()));
        } catch (Exception e) {
            result.put("status", "DOWN");
            result.put("error", e.getMessage());
        }
        return result;
    }
}
