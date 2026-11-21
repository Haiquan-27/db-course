package com.db.course.neo4j.job;

import com.db.course.neo4j.config.Neo4jConnectionManager;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * GraphEnrichJob — Compute user social influence scores from Neo4j graph
 * and write results to MySQL t_user_graph_score for use by Spark TagExtractionJob.
 *
 * <p>Phase 9 of the graph pipeline. Runs after GraphBuildJob.
 *
 * <p>Computes per-user:
 * <ul>
 *   <li>neighbor_count: number of distinct neighbors via CO_VISIT and CO_TASTE</li>
 *   <li>max_similarity: highest similarity score among all edges</li>
 *   <li>edge_count: total number of relationships</li>
 *   <li>influence_score: neighbor_count * average_similarity</li>
 *   <li>graph_segment: social_influencer / community_hub / isolated</li>
 * </ul>
 *
 * <p>Usage:
 * <pre>
 * java -jar neo4j-graph-enrich.jar \
 *   --neo4j-uri bolt://localhost:7687 \
 *   --neo4j-user neo4j \
 *   --neo4j-password <neo4j-password> \
 *   --mysql-url jdbc:mysql://localhost:3306/db_course \
 *   --mysql-user root \
 *   --mysql-password root
 * </pre>
 */
public class GraphEnrichJob {

    private static final Logger LOG = LoggerFactory.getLogger(GraphEnrichJob.class);

    public static void main(String[] args) {
        Map<String, String> params = parseArgs(args);

        String neo4jUri = params.getOrDefault("--neo4j-uri", "bolt://n3:7687");
        String neo4jUser = params.getOrDefault("--neo4j-user", "neo4j");
        String neo4jPassword = params.getOrDefault("--neo4j-password",
                System.getenv().getOrDefault("NEO4J_PASSWORD", ""));
        String mysqlUrl = params.getOrDefault("--mysql-url",
                "jdbc:mysql://n1:3306/db_course_dining?useSSL=false&serverTimezone=Asia/Shanghai");
        String mysqlUser = params.getOrDefault("--mysql-user", "root");
        String mysqlPassword = params.getOrDefault("--mysql-password", "root");

        Instant start = Instant.now();
        LOG.info("[GraphEnrichJob] Starting...");

        Driver driver = null;
        Connection mysqlConn = null;

        try {
            // Connect to Neo4j
            driver = Neo4jConnectionManager.createDriver(neo4jUri, neo4jUser, neo4jPassword);

            // Connect to MySQL
            mysqlConn = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);

            // Ensure table exists
            createTableIfNotExists(mysqlConn);

            // Compute influence scores from Neo4j
            computeAndWriteInfluenceScores(driver, mysqlConn);

            LOG.info("[GraphEnrichJob] Completed in {}ms", java.time.Duration.between(start, Instant.now()).toMillis());

        } catch (Exception e) {
            LOG.error("[GraphEnrichJob] Failed: {}", e.getMessage(), e);
            System.exit(1);
        } finally {
            if (driver != null) driver.close();
            if (mysqlConn != null) {
                try { mysqlConn.close(); } catch (Exception ignored) {}
            }
        }
    }

    private static void createTableIfNotExists(Connection mysqlConn) throws Exception {
        String sql = "CREATE TABLE IF NOT EXISTS t_user_graph_score (" +
            "user_id VARCHAR(64) PRIMARY KEY," +
            "neighbor_count INT DEFAULT 0," +
            "max_similarity DOUBLE DEFAULT 0," +
            "edge_count INT DEFAULT 0," +
            "influence_score DOUBLE DEFAULT 0," +
            "graph_segment VARCHAR(32)," +
            "updated_at DATETIME" +
            ")";
        try (Statement stmt = mysqlConn.createStatement()) {
            stmt.execute(sql);
            LOG.info("[GraphEnrichJob] Ensured t_user_graph_score table exists");
        }
    }

    private static void computeAndWriteInfluenceScores(Driver driver, Connection mysqlConn) throws Exception {
        String cypher = "MATCH (u:User)-[r:CO_VISIT|CO_TASTE]-(neighbor:User) " +
            "WITH u, count(DISTINCT neighbor) AS neighbor_count, " +
            "max(r.similarity) AS max_similarity, " +
            "count(r) AS edge_count, " +
            "avg(r.similarity) AS avg_similarity " +
            "RETURN u.user_id AS user_id, " +
            "neighbor_count, " +
            "max_similarity, " +
            "edge_count, " +
            "avg_similarity " +
            "ORDER BY neighbor_count DESC";

        String upsertSql = "INSERT INTO t_user_graph_score (user_id, neighbor_count, max_similarity, edge_count, influence_score, graph_segment, updated_at) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?) " +
            "ON DUPLICATE KEY UPDATE " +
            "neighbor_count = VALUES(neighbor_count), " +
            "max_similarity = VALUES(max_similarity), " +
            "edge_count = VALUES(edge_count), " +
            "influence_score = VALUES(influence_score), " +
            "graph_segment = VALUES(graph_segment), " +
            "updated_at = VALUES(updated_at)";

        try (Session session = driver.session(SessionConfig.forDatabase("neo4j"));
             PreparedStatement pstmt = mysqlConn.prepareStatement(upsertSql)) {

            Result result = session.run(cypher);
            int count = 0;

            while (result.hasNext()) {
                Record record = result.next();
                String userId = record.get("user_id").asString();
                int neighborCount = record.get("neighbor_count").asInt();
                double maxSimilarity = record.get("max_similarity").asDouble(0.0);
                int edgeCount = record.get("edge_count").asInt();
                double avgSimilarity = record.get("avg_similarity").asDouble(0.0);

                double influenceScore = neighborCount * avgSimilarity;
                String graphSegment = classifySegment(neighborCount, edgeCount, influenceScore);

                pstmt.setString(1, userId);
                pstmt.setInt(2, neighborCount);
                pstmt.setDouble(3, maxSimilarity);
                pstmt.setInt(4, edgeCount);
                pstmt.setDouble(5, Math.round(influenceScore * 10000.0) / 10000.0);
                pstmt.setString(6, graphSegment);
                pstmt.setTimestamp(7, Timestamp.valueOf(java.time.LocalDateTime.now()));
                pstmt.addBatch();

                count++;
                if (count % 500 == 0) {
                    pstmt.executeBatch();
                    LOG.info("[GraphEnrichJob] Written {} user scores", count);
                }
            }

            pstmt.executeBatch();
            LOG.info("[GraphEnrichJob] Total {} user graph scores written", count);

            // Insert isolated users (those with no edges)
            insertIsolatedUsers(driver, mysqlConn);

        } catch (Exception e) {
            LOG.error("[GraphEnrichJob] Error computing influence scores: {}", e.getMessage(), e);
            throw e;
        }
    }

    private static void insertIsolatedUsers(Driver driver, Connection mysqlConn) throws Exception {
        String cypher = "MATCH (u:User) " +
            "WHERE NOT (u)-[:CO_VISIT|CO_TASTE]-(:User) " +
            "RETURN u.user_id AS user_id";

        String upsertSql = "INSERT INTO t_user_graph_score (user_id, neighbor_count, max_similarity, edge_count, influence_score, graph_segment, updated_at) " +
            "VALUES (?, 0, 0, 0, 0, 'isolated', ?) " +
            "ON DUPLICATE KEY UPDATE " +
            "neighbor_count = 0, max_similarity = 0, edge_count = 0, " +
            "influence_score = 0, graph_segment = 'isolated', updated_at = VALUES(updated_at)";

        try (Session session = driver.session(SessionConfig.forDatabase("neo4j"));
             PreparedStatement pstmt = mysqlConn.prepareStatement(upsertSql)) {

            Result result = session.run(cypher);
            int count = 0;

            while (result.hasNext()) {
                Record record = result.next();
                pstmt.setString(1, record.get("user_id").asString());
                pstmt.setTimestamp(2, Timestamp.valueOf(java.time.LocalDateTime.now()));
                pstmt.addBatch();
                count++;
                if (count % 500 == 0) {
                    pstmt.executeBatch();
                }
            }
            pstmt.executeBatch();
            LOG.info("[GraphEnrichJob] Inserted {} isolated users", count);
        }
    }

    private static String classifySegment(int neighborCount, int edgeCount, double influenceScore) {
        if (neighborCount > 10 && influenceScore > 3.0) {
            return "social_influencer";
        } else if (edgeCount > 20) {
            return "community_hub";
        } else {
            return "normal";
        }
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> params = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length && !args[i + 1].startsWith("--")) {
                params.put(args[i], args[i + 1]);
                i++;
            } else if (args[i].startsWith("--") && args[i].contains("=")) {
                int idx = args[i].indexOf("=");
                params.put(args[i].substring(0, idx), args[i].substring(idx + 1));
            }
        }
        return params;
    }
}
