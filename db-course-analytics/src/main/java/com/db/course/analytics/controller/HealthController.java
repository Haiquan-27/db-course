package com.db.course.analytics.controller;

import com.db.course.common.dto.ApiResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Health check for the middleware the analytics API actually depends on.
 *
 * Every check here is a <em>real</em> probe — it opens a connection and runs the
 * cheapest possible statement. The previous version reported
 * {@code CHECK_CONFIGURED} for most components, which is indistinguishable from
 * "broken" when you are staring at a degraded dashboard.
 *
 * <ul>
 *   <li>MySQL  — {@code SELECT 1} on the ADS serving database (the fast path)</li>
 *   <li>Redis  — {@code PING} (the cache in front of the ADS tables)</li>
 *   <li>Spark  — opens a session to the Spark Thrift Server (the per-user slow path)</li>
 * </ul>
 */
@Slf4j
@RestController
@RequestMapping("/api/health")
public class HealthController {

    private final Environment environment;
    private final StringRedisTemplate redisTemplate;
    private final ObjectProvider<DataSource> dataSourceProvider;

    @Value("${analytics.spark.jdbc-url:}")
    private String sparkJdbcUrl;

    public HealthController(Environment environment,
                            StringRedisTemplate redisTemplate,
                            ObjectProvider<DataSource> dataSourceProvider) {
        this.environment = environment;
        this.redisTemplate = redisTemplate;
        this.dataSourceProvider = dataSourceProvider;
    }

    @GetMapping
    public ApiResponse<Map<String, Object>> health() {
        Map<String, Object> status = new LinkedHashMap<>();
        Map<String, Object> checks = new LinkedHashMap<>();

        status.put("application", "db-course-analytics");
        status.put("active_profiles", Arrays.toString(environment.getActiveProfiles()));

        checks.put("mysql", checkMysql());
        checks.put("redis", checkRedis());
        checks.put("spark_thrift", checkSparkThrift());
        status.put("checks", checks);

        boolean allHealthy = checks.values().stream()
                .allMatch(v -> v instanceof Map && "UP".equals(((Map<?, ?>) v).get("status")));
        status.put("overall_status", allHealthy ? "UP" : "DEGRADED");
        return ApiResponse.ok(status);
    }

    private Map<String, Object> checkMysql() {
        Map<String, Object> result = new HashMap<>();
        DataSource ds = dataSourceProvider.getIfAvailable();
        if (ds == null) {
            result.put("status", "DOWN");
            result.put("error", "no DataSource bean configured");
            return result;
        }
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT 1")) {
            rs.next();
            result.put("status", "UP");
            result.put("url", conn.getMetaData().getURL());
        } catch (Exception e) {
            result.put("status", "DOWN");
            result.put("error", e.getMessage());
        }
        return result;
    }

    private Map<String, Object> checkRedis() {
        Map<String, Object> result = new HashMap<>();
        // ping 成功返回的字面量就是 "PONG"。原来写的是 "UP".equalsIgnoreCase(pong)，
        // 拿 "UP" 去比一个永远是 "PONG" 的返回值 —— 恒为 false，于是 Redis 再健康
        // 也永远报 DEGRADED，还会把 overall_status 一起拖下水（监控上是常驻假警报）。
        // 连接必须自己关：每次探活漏一条连接，跑久了就是连接数只增不减。
        try (RedisConnection conn = redisTemplate.getConnectionFactory().getConnection()) {
            String pong = conn.ping();
            result.put("status", "PONG".equalsIgnoreCase(pong) ? "UP" : "DEGRADED");
            result.put("ping", pong);
        } catch (Exception e) {
            result.put("status", "DOWN");
            result.put("error", e.getMessage());
        }
        return result;
    }

    /**
     * The Spark Thrift Server is the per-user query path. It is intentionally allowed to be
     * DOWN without taking the API down: every pre-aggregated endpoint keeps working.
     */
    private Map<String, Object> checkSparkThrift() {
        Map<String, Object> result = new HashMap<>();
        if (sparkJdbcUrl == null || sparkJdbcUrl.isBlank()) {
            result.put("status", "NOT_CONFIGURED");
            result.put("note", "set analytics.spark.jdbc-url to enable per-user point queries");
            return result;
        }
        try (Connection conn = java.sql.DriverManager.getConnection(sparkJdbcUrl);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT 1")) {
            rs.next();
            result.put("status", "UP");
            result.put("url", sparkJdbcUrl);
        } catch (Exception e) {
            result.put("status", "DOWN");
            result.put("error", e.getMessage());
        }
        return result;
    }
}
