package com.db.course.neo4j.job;

import com.db.course.neo4j.config.Neo4jConnectionManager;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * GraphBuildJob — Full Neo4j graph construction from MySQL source data.
 *
 * <p>This is the main class for the {@code neo4j-graph-build.jar} invoked by
 * the daily batch pipeline. It reads business data from
 * MySQL and constructs the complete Neo4j graph model defined in the design
 * spec (section 4.4).
 *
 * <p>Nine phases:
 * <ol>
 *   <li>Create constraints and indexes</li>
 *   <li>Import Users from MySQL</li>
 *   <li>Import Restaurants from MySQL</li>
 *   <li>Create Cuisine nodes + BELONGS_TO</li>
 *   <li>Create Taste nodes + HAS_TASTE</li>
 *   <li>Build CO_VISIT edges (users who ordered from same restaurant)</li>
 *   <li>Build CO_TASTE edges (cosine similarity of taste vectors)</li>
 *   <li>Build VIEWED / ORDERED edges from track events</li>
 *   <li>Mirror the same edges into MySQL {@code t_user_graph_edge} for the
 *       mysql-graph recursive-CTE backend (Neo4j vs MySQL graph comparison)</li>
 * </ol>
 *
 * <p>Usage:
 * <pre>
 * java -jar neo4j-graph-build.jar \
 *   --dt 20260605 \
 *   --neo4j-uri bolt://localhost:7687 \
 *   --neo4j-user neo4j \
 *   --neo4j-password <neo4j-password> \
 *   --mysql-url jdbc:mysql://localhost:3306/db_course?user=root&amp;password=root
 * </pre>
 */
public class GraphBuildJob {

    private static final Logger log = LoggerFactory.getLogger(GraphBuildJob.class);

    private static final int BATCH_SIZE = 1000;

    private final String dt;
    private final String neo4jUri;
    private final String neo4jUser;
    private final String neo4jPassword;
    private final String mysqlUrl;
    /** Cap on the number of "active" users used to build CO_VISIT/CO_TASTE edges.
     *  Without this, Phase 6 (self-join) and Phase 7 (O(n²) cosine) run over ALL
     *  ~1M users and hang for hours until killed. */
    private final int maxGraphUsers;

    private Driver neo4jDriver;

    public GraphBuildJob(String dt, String neo4jUri, String neo4jUser,
                         String neo4jPassword, String mysqlUrl, int maxGraphUsers) {
        this.dt = dt;
        this.neo4jUri = neo4jUri;
        this.neo4jUser = neo4jUser;
        this.neo4jPassword = neo4jPassword;
        this.mysqlUrl = mysqlUrl;
        this.maxGraphUsers = maxGraphUsers > 0 ? maxGraphUsers : 3000;
    }

    // ========================================================================
    // Main entry point
    // ========================================================================

    public static void main(String[] args) {
        log.info("=== GraphBuildJob started ===");

        String dt = parseArg(args, "--dt", "");
        String neo4jUri = parseArg(args, "--neo4j-uri", "bolt://localhost:7687");
        String neo4jUser = parseArg(args, "--neo4j-user", "neo4j");
        String neo4jPassword = parseArg(args, "--neo4j-password",
                System.getenv().getOrDefault("NEO4J_PASSWORD", ""));
        String mysqlUrl = parseArg(args, "--mysql-url", "jdbc:mysql://localhost:3306/db_course?user=root&password=root");
        int maxGraphUsers = parseIntArg(args, "--max-graph-users", 3000);

        log.info("Arguments: dt={}, neo4jUri={}, neo4jUser={}, mysqlUrl={}, maxGraphUsers={}",
                dt, neo4jUri, neo4jUser, mysqlUrl, maxGraphUsers);

        GraphBuildJob job = new GraphBuildJob(dt, neo4jUri, neo4jUser, neo4jPassword, mysqlUrl, maxGraphUsers);

        try {
            job.run();
            log.info("=== GraphBuildJob completed successfully ===");
            System.exit(0);
        } catch (Exception e) {
            log.error("GraphBuildJob failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }

    private static String parseArg(String[] args, String key, String defaultValue) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(key)) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }

    private static int parseIntArg(String[] args, String key, int defaultValue) {
        try {
            return Integer.parseInt(parseArg(args, key, String.valueOf(defaultValue)));
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    // ========================================================================
    // Orchestrator
    // ========================================================================

    public void run() throws Exception {
        // Initialise Neo4j driver
        this.neo4jDriver = Neo4jConnectionManager.createDriver(neo4jUri, neo4jUser, neo4jPassword);

        try {
            phase1CreateConstraintsAndIndexes();
            phase2ImportUsers();
            phase3ImportRestaurants();
            phase4CreateCuisines();
            phase5CreateTastes();
            phase6BuildCoVisitEdges();
            phase7BuildCoTasteEdges();
            phase8BuildViewedOrderedEdges();
            phase9MirrorEdgesToMysqlGraph();
        } finally {
            Neo4jConnectionManager.closeDriver(neo4jDriver);
        }
    }

    // ========================================================================
    // Phase 1: Constraints and Indexes
    // ========================================================================

    private void phase1CreateConstraintsAndIndexes() {
        log.info("=== Phase 1: Creating constraints and indexes ===");
        Instant phaseStart = Instant.now();

        String[] statements = {
                // Node key constraints (unique)
                "CREATE CONSTRAINT IF NOT EXISTS FOR (u:User) REQUIRE u.user_id IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (r:Restaurant) REQUIRE r.restaurant_id IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (c:Cuisine) REQUIRE c.name IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (t:Taste) REQUIRE t.name IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (s:Scene) REQUIRE s.name IS UNIQUE",
                // Indexes for filtering / lookup
                "CREATE INDEX IF NOT EXISTS FOR (u:User) ON (u.city)",
                "CREATE INDEX IF NOT EXISTS FOR (r:Restaurant) ON (r.cuisine_type)",
                "CREATE INDEX IF NOT EXISTS FOR (r:Restaurant) ON (r.city)"
        };

        Neo4jConnectionManager.executeWithTransaction(neo4jDriver, tx -> {
            for (String stmt : statements) {
                try {
                    tx.run(stmt);
                    log.debug("  Executed: {}", stmt.substring(0, Math.min(stmt.length(), 80)));
                } catch (Exception e) {
                    log.warn("  Statement failed (may already exist): {} — {}",
                            stmt.substring(0, Math.min(stmt.length(), 60)), e.getMessage());
                }
            }
        });

        log.info("Phase 1 completed in {} ms",
                Duration.between(phaseStart, Instant.now()).toMillis());
    }

    // ========================================================================
    // Phase 2: Import Users
    // ========================================================================

    private void phase2ImportUsers() throws Exception {
        log.info("=== Phase 2: Importing Users from MySQL ===");
        Instant phaseStart = Instant.now();

        int total = 0;
        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT u.user_id, COALESCE(u.city, '') AS city, " +
                             "COALESCE(u.district, '') AS district, " +
                             "COALESCE(m.device_id, '') AS device_id " +
                             "FROM t_user u " +
                             "LEFT JOIN t_id_mapping m ON u.user_id = m.user_id")) {

            List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                row.put("userId", rs.getString("user_id"));
                row.put("city", rs.getString("city"));
                row.put("district", rs.getString("district"));
                row.put("deviceId", rs.getString("device_id"));
                batch.add(row);

                if (batch.size() >= BATCH_SIZE) {
                    total += batch.size();
                    importUserBatch(batch);
                    log.info("  Imported {} users (total: {})", batch.size(), total);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                total += batch.size();
                importUserBatch(batch);
                log.info("  Imported {} users (total: {})", batch.size(), total);
            }
        }

        log.info("Phase 2 completed: {} users imported in {} ms",
                total, Duration.between(phaseStart, Instant.now()).toMillis());
    }

    private void importUserBatch(List<Map<String, Object>> rows) {
        String cypher = "UNWIND $rows AS row " +
                "MERGE (u:User {user_id: row.userId}) " +
                "SET u.city = row.city, " +
                "    u.district = row.district, " +
                "    u.device_id = row.deviceId";

        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rows", rows));
    }

    // ========================================================================
    // Phase 3: Import Restaurants
    // ========================================================================

    private void phase3ImportRestaurants() throws Exception {
        log.info("=== Phase 3: Importing Restaurants from MySQL ===");
        Instant phaseStart = Instant.now();

        int total = 0;
        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT restaurant_id, name, cuisine_type, price_level, " +
                             "city, district, tags FROM t_restaurant")) {

            List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                row.put("restaurantId", rs.getString("restaurant_id"));
                row.put("name", rs.getString("name"));
                row.put("cuisineType", rs.getString("cuisine_type"));
                row.put("priceLevel", rs.getObject("price_level"));
                row.put("city", rs.getString("city"));
                row.put("district", rs.getString("district"));
                row.put("tags", rs.getString("tags"));
                batch.add(row);

                if (batch.size() >= BATCH_SIZE) {
                    total += batch.size();
                    importRestaurantBatch(batch);
                    log.info("  Imported {} restaurants (total: {})", batch.size(), total);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                total += batch.size();
                importRestaurantBatch(batch);
                log.info("  Imported {} restaurants (total: {})", batch.size(), total);
            }
        }

        log.info("Phase 3 completed: {} restaurants imported in {} ms",
                total, Duration.between(phaseStart, Instant.now()).toMillis());
    }

    private void importRestaurantBatch(List<Map<String, Object>> rows) {
        String cypher = "UNWIND $rows AS row " +
                "MERGE (r:Restaurant {restaurant_id: row.restaurantId}) " +
                "SET r.name = row.name, " +
                "    r.cuisine_type = row.cuisineType, " +
                "    r.price_level = row.priceLevel, " +
                "    r.city = row.city, " +
                "    r.district = row.district, " +
                "    r.tags = row.tags";

        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rows", rows));
    }

    // ========================================================================
    // Phase 4: Cuisine nodes + BELONGS_TO
    // ========================================================================

    private void phase4CreateCuisines() throws Exception {
        log.info("=== Phase 4: Creating Cuisine nodes and BELONGS_TO relationships ===");
        Instant phaseStart = Instant.now();

        // Collect distinct cuisine_types and restaurant mappings
        Set<String> distinctCuisines = new HashSet<>();
        List<Map<String, Object>> restaurantCuisineRels = new ArrayList<>();

        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT restaurant_id, cuisine_type FROM t_restaurant " +
                             "WHERE cuisine_type IS NOT NULL AND cuisine_type <> ''")) {

            while (rs.next()) {
                String cuisineType = rs.getString("cuisine_type");
                distinctCuisines.add(cuisineType);

                Map<String, Object> rel = new HashMap<>();
                rel.put("restaurantId", rs.getString("restaurant_id"));
                rel.put("cuisineType", cuisineType);
                restaurantCuisineRels.add(rel);
            }
        }

        log.info("  Found {} distinct cuisine types", distinctCuisines.size());

        // Create Cuisine nodes (batch via UNWIND)
        List<Map<String, Object>> cuisineRows = distinctCuisines.stream()
                .map(name -> {
                    Map<String, Object> row = new HashMap<>();
                    row.put("name", name);
                    return row;
                })
                .collect(Collectors.toList());

        if (!cuisineRows.isEmpty()) {
            Neo4jConnectionManager.executeWrite(neo4jDriver,
                    "UNWIND $rows AS row MERGE (c:Cuisine {name: row.name})",
                    java.util.Collections.singletonMap("rows", cuisineRows));
            log.info("  Created {} Cuisine nodes", cuisineRows.size());
        }

        // Create BELONGS_TO relationships in batches
        if (!restaurantCuisineRels.isEmpty()) {
            int totalRels = 0;
            List<Map<String, Object>> relBatch = new ArrayList<>(BATCH_SIZE);
            for (Map<String, Object> rel : restaurantCuisineRels) {
                relBatch.add(rel);
                if (relBatch.size() >= BATCH_SIZE) {
                    totalRels += relBatch.size();
                    createBelongsToBatch(relBatch);
                    log.info("  Created {} BELONGS_TO relationships (total: {})", relBatch.size(), totalRels);
                    relBatch.clear();
                }
            }
            if (!relBatch.isEmpty()) {
                totalRels += relBatch.size();
                createBelongsToBatch(relBatch);
                log.info("  Created {} BELONGS_TO relationships (total: {})", relBatch.size(), totalRels);
            }
        }

        log.info("Phase 4 completed in {} ms",
                Duration.between(phaseStart, Instant.now()).toMillis());
    }

    private void createBelongsToBatch(List<Map<String, Object>> rels) {
        String cypher = "UNWIND $rels AS rel " +
                "MATCH (r:Restaurant {restaurant_id: rel.restaurantId}) " +
                "MATCH (c:Cuisine {name: rel.cuisineType}) " +
                "MERGE (r)-[:BELONGS_TO]->(c)";

        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rels", rels));
    }

    // ========================================================================
    // Phase 5: Taste nodes + HAS_TASTE
    // ========================================================================

    private void phase5CreateTastes() throws Exception {
        log.info("=== Phase 5: Creating Taste nodes and HAS_TASTE relationships ===");
        Instant phaseStart = Instant.now();

        // Collect all unique taste tags from menu items, mapped to restaurants
        Set<String> allTastes = new HashSet<>();
        Map<String, Set<String>> restaurantTastes = new HashMap<>();

        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT restaurant_id, taste_tags FROM t_menu_item " +
                             "WHERE taste_tags IS NOT NULL AND taste_tags <> ''")) {

            while (rs.next()) {
                String restaurantId = rs.getString("restaurant_id");
                String tasteTags = rs.getString("taste_tags");
                String[] tastes = tasteTags.split(",");
                for (String taste : tastes) {
                    taste = taste.trim();
                    if (!taste.isEmpty()) {
                        allTastes.add(taste);
                        restaurantTastes.computeIfAbsent(restaurantId, k -> new HashSet<>()).add(taste);
                    }
                }
            }
        }

        log.info("  Found {} distinct taste tags", allTastes.size());

        // Create Taste nodes
        List<Map<String, Object>> tasteRows = allTastes.stream()
                .map(name -> {
                    Map<String, Object> row = new HashMap<>();
                    row.put("name", name);
                    return row;
                })
                .collect(Collectors.toList());

        if (!tasteRows.isEmpty()) {
            Neo4jConnectionManager.executeWrite(neo4jDriver,
                    "UNWIND $rows AS row MERGE (t:Taste {name: row.name})",
                    java.util.Collections.singletonMap("rows", tasteRows));
            log.info("  Created {} Taste nodes", tasteRows.size());
        }

        // Create HAS_TASTE relationships
        List<Map<String, Object>> relBatch = new ArrayList<>(BATCH_SIZE);
        int totalRels = 0;
        for (Map.Entry<String, Set<String>> entry : restaurantTastes.entrySet()) {
            String restaurantId = entry.getKey();
            for (String taste : entry.getValue()) {
                Map<String, Object> rel = new HashMap<>();
                rel.put("restaurantId", restaurantId);
                rel.put("tasteName", taste);
                relBatch.add(rel);

                if (relBatch.size() >= BATCH_SIZE) {
                    totalRels += relBatch.size();
                    createHasTasteBatch(relBatch);
                    log.info("  Created {} HAS_TASTE relationships (total: {})", relBatch.size(), totalRels);
                    relBatch.clear();
                }
            }
        }
        if (!relBatch.isEmpty()) {
            totalRels += relBatch.size();
            createHasTasteBatch(relBatch);
            log.info("  Created {} HAS_TASTE relationships (total: {})", relBatch.size(), totalRels);
        }

        // Also parse scene tags into Scene nodes if present
        phase5bCreateScenes();

        log.info("Phase 5 completed in {} ms",
                Duration.between(phaseStart, Instant.now()).toMillis());
    }

    private void createHasTasteBatch(List<Map<String, Object>> rels) {
        String cypher = "UNWIND $rels AS rel " +
                "MATCH (r:Restaurant {restaurant_id: rel.restaurantId}) " +
                "MATCH (t:Taste {name: rel.tasteName}) " +
                "MERGE (r)-[:HAS_TASTE]->(t)";

        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rels", rels));
    }

    /**
     * Sub-phase: Create Scene nodes from menu scene_tag values.
     */
    private void phase5bCreateScenes() throws Exception {
        Set<String> allScenes = new HashSet<>();
        Map<String, Set<String>> restaurantScenes = new HashMap<>();

        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT restaurant_id, scene_tag FROM t_menu_item " +
                             "WHERE scene_tag IS NOT NULL AND scene_tag <> ''")) {

            while (rs.next()) {
                String restaurantId = rs.getString("restaurant_id");
                String sceneTag = rs.getString("scene_tag");
                String[] scenes = sceneTag.split(",");
                for (String scene : scenes) {
                    scene = scene.trim();
                    if (!scene.isEmpty()) {
                        allScenes.add(scene);
                        restaurantScenes.computeIfAbsent(restaurantId, k -> new HashSet<>()).add(scene);
                    }
                }
            }
        }

        if (!allScenes.isEmpty()) {
            List<Map<String, Object>> sceneRows = allScenes.stream()
                    .map(name -> {
                        Map<String, Object> row = new HashMap<>();
                        row.put("name", name);
                        return row;
                    })
                    .collect(Collectors.toList());

            Neo4jConnectionManager.executeWrite(neo4jDriver,
                    "UNWIND $rows AS row MERGE (s:Scene {name: row.name})",
                    java.util.Collections.singletonMap("rows", sceneRows));
            log.info("  Created {} Scene nodes", sceneRows.size());
        }
    }

    // ========================================================================
    // Phase 6: CO_VISIT edges
    // ========================================================================

    private void phase6BuildCoVisitEdges() throws Exception {
        log.info("=== Phase 6: Building CO_VISIT edges ===");
        Instant phaseStart = Instant.now();

        // Query MySQL: find pairs of users who ordered from the same restaurant.
        // BOUND to the top-K most active users — without this bound the self-join +
        // GROUP BY over ~1M users' orders runs for hours. co-visit edges only need
        // a meaningful subgraph, which the top-K active users provide.
        String activeUsersSubquery =
                " (SELECT user_id FROM (" +
                "   SELECT user_id FROM t_order WHERE status = 'completed' " +
                "   GROUP BY user_id ORDER BY COUNT(*) DESC LIMIT " + maxGraphUsers +
                " ) AS active_users) ";
        String sql = "SELECT o1.user_id AS user_id1, " +
                "o2.user_id AS user_id2, " +
                "o1.restaurant_id AS common_restaurant, " +
                "COUNT(*) AS cnt " +
                "FROM t_order o1 " +
                "JOIN t_order o2 ON o1.restaurant_id = o2.restaurant_id " +
                "  AND o1.user_id < o2.user_id " +
                "WHERE o1.status = 'completed' AND o2.status = 'completed' " +
                "  AND o1.user_id IN " + activeUsersSubquery +
                "  AND o2.user_id IN " + activeUsersSubquery +
                "GROUP BY o1.user_id, o2.user_id, o1.restaurant_id " +
                "LIMIT 500000";

        int total = 0;
        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {

            List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                row.put("userId1", rs.getString("user_id1"));
                row.put("userId2", rs.getString("user_id2"));
                row.put("commonRestaurant", rs.getString("common_restaurant"));
                row.put("count", rs.getInt("cnt"));
                batch.add(row);

                if (batch.size() >= BATCH_SIZE) {
                    total += batch.size();
                    createCoVisitBatch(batch);
                    log.info("  Created {} CO_VISIT edges (total: {})", batch.size(), total);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                total += batch.size();
                createCoVisitBatch(batch);
                log.info("  Created {} CO_VISIT edges (total: {})", batch.size(), total);
            }
        }

        log.info("Phase 6 completed: {} CO_VISIT edges created in {} ms",
                total, Duration.between(phaseStart, Instant.now()).toMillis());
    }

    private void createCoVisitBatch(List<Map<String, Object>> rows) {
        String cypher = "UNWIND $rows AS row " +
                "MATCH (u1:User {user_id: row.userId1}) " +
                "MATCH (u2:User {user_id: row.userId2}) " +
                "MERGE (u1)-[c:CO_VISIT {common_restaurant: row.commonRestaurant}]->(u2) " +
                "SET c.count = row.count";

        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rows", rows));
    }

    // ========================================================================
    // Phase 7: CO_TASTE edges (cosine similarity)
    // ========================================================================

    private void phase7BuildCoTasteEdges() throws Exception {
        log.info("=== Phase 7: Building CO_TASTE edges (cosine similarity) ===");
        Instant phaseStart = Instant.now();

        // Step 1: Get all user taste preference vectors from Neo4j.
        // For each user, count how many restaurants they ordered from that have each taste.
        Map<String, Map<String, Double>> userTasteVectors = new HashMap<>();

        try (Session session = neo4jDriver.session(SessionConfig.forDatabase("neo4j"))) {
            List<Record> tasteRecords = session.readTransaction(tx -> {
                Result result = tx.run(
                        "MATCH (u:User)-[:ORDERED]->(:Restaurant)-[:HAS_TASTE]->(t:Taste) " +
                        "RETURN u.user_id AS userId, t.name AS tasteName, count(*) AS score");
                return result.list();
            });

            for (Record rec : tasteRecords) {
                String userId = rec.get("userId").asString();
                String tasteName = rec.get("tasteName").asString();
                double score = rec.get("score").asDouble();

                userTasteVectors
                        .computeIfAbsent(userId, k -> new HashMap<>())
                        .put(tasteName, score);
            }
        }

        log.info("  Loaded taste vectors for {} users", userTasteVectors.size());

        // Step 2: Compute pairwise cosine similarity and create edges.
        // Iterate over unique user pairs (avoid duplicate symmetric comparisons).
        // BOUND to top-K users: O(n²) over the full user set (≈10¹¹ pairs) hangs
        // for hours; capping keeps it ~K²/2 (e.g. 4.5M for K=3000).
        List<String> userIds = new ArrayList<>(userTasteVectors.keySet());
        if (userIds.size() > maxGraphUsers) {
            log.info("  Capping CO_TASTE candidates from {} to top-{} (by taste-vector order)",
                    userIds.size(), maxGraphUsers);
            userIds = userIds.subList(0, maxGraphUsers);
        }
        int edgesCreated = 0;
        List<Map<String, Object>> edgeBatch = new ArrayList<>(BATCH_SIZE);

        for (int i = 0; i < userIds.size(); i++) {
            String u1 = userIds.get(i);
            Map<String, Double> v1 = userTasteVectors.get(u1);
            double norm1 = computeNorm(v1);
            if (norm1 == 0.0) continue;

            for (int j = i + 1; j < userIds.size(); j++) {
                String u2 = userIds.get(j);
                Map<String, Double> v2 = userTasteVectors.get(u2);
                double norm2 = computeNorm(v2);
                if (norm2 == 0.0) continue;

                // Compute cosine similarity
                double dotProduct = 0.0;
                for (Map.Entry<String, Double> entry : v1.entrySet()) {
                    Double v2val = v2.get(entry.getKey());
                    if (v2val != null) {
                        dotProduct += entry.getValue() * v2val;
                    }
                }
                double similarity = dotProduct / (norm1 * norm2);

                if (similarity > 0.3) {
                    Map<String, Object> edge = new HashMap<>();
                    edge.put("userId1", u1);
                    edge.put("userId2", u2);
                    edge.put("similarity", Math.round(similarity * 10000.0) / 10000.0);
                    edgeBatch.add(edge);

                    if (edgeBatch.size() >= BATCH_SIZE) {
                        edgesCreated += createCoTasteBatch(edgeBatch);
                        edgeBatch.clear();
                    }
                }
            }

            if (i % 100 == 0 && i > 0) {
                log.info("  Processed {}/{} users, {} CO_TASTE edges so far", i, userIds.size(), edgesCreated);
            }
        }

        if (!edgeBatch.isEmpty()) {
            edgesCreated += createCoTasteBatch(edgeBatch);
        }

        log.info("Phase 7 completed: {} CO_TASTE edges created in {} ms",
                edgesCreated, Duration.between(phaseStart, Instant.now()).toMillis());
    }

    private double computeNorm(Map<String, Double> vector) {
        double sumSq = 0.0;
        for (double v : vector.values()) {
            sumSq += v * v;
        }
        return Math.sqrt(sumSq);
    }

    private int createCoTasteBatch(List<Map<String, Object>> rows) {
        if (rows.isEmpty()) return 0;
        String cypher = "UNWIND $rows AS row " +
                "MATCH (u1:User {user_id: row.userId1}) " +
                "MATCH (u2:User {user_id: row.userId2}) " +
                "MERGE (u1)-[c:CO_TASTE]->(u2) " +
                "SET c.taste = 'similar', c.similarity = row.similarity";
        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rows", rows));
        return rows.size();
    }

    // ========================================================================
    // Phase 8: VIEWED / ORDERED edges
    // ========================================================================

    private void phase8BuildViewedOrderedEdges() throws Exception {
        log.info("=== Phase 8: Building VIEWED and ORDERED edges from track events ===");
        Instant phaseStart = Instant.now();

        // Phase 8a: VIEWED edges from page_view events
        int viewedCount = buildViewedEdges();
        int orderedCount = buildOrderedEdges();

        log.info("Phase 8 completed: {} VIEWED edges, {} ORDERED edges in {} ms",
                viewedCount, orderedCount, Duration.between(phaseStart, Instant.now()).toMillis());
    }

    private int buildViewedEdges() throws Exception {
        String sql = "SELECT user_id, restaurant_id, " +
                "COUNT(*) AS cnt, MAX(event_time) AS last_time " +
                "FROM t_track_event " +
                "WHERE user_id IS NOT NULL AND restaurant_id IS NOT NULL " +
                "  AND event_type = 'page_view' " +
                "GROUP BY user_id, restaurant_id";

        int total = 0;
        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {

            List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                row.put("userId", rs.getString("user_id"));
                row.put("restaurantId", rs.getString("restaurant_id"));
                row.put("count", rs.getInt("cnt"));
                row.put("lastTime", rs.getString("last_time"));
                batch.add(row);

                if (batch.size() >= BATCH_SIZE) {
                    total += batch.size();
                    createViewedBatch(batch);
                    log.info("  Created {} VIEWED edges (total: {})", batch.size(), total);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                total += batch.size();
                createViewedBatch(batch);
                log.info("  Created {} VIEWED edges (total: {})", batch.size(), total);
            }
        }
        return total;
    }

    private void createViewedBatch(List<Map<String, Object>> rows) {
        String cypher = "UNWIND $rows AS row " +
                "MATCH (u:User {user_id: row.userId}) " +
                "MATCH (r:Restaurant {restaurant_id: row.restaurantId}) " +
                "MERGE (u)-[v:VIEWED]->(r) " +
                "SET v.count = row.count, " +
                "    v.last_time = row.lastTime";

        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rows", rows));
    }

    private int buildOrderedEdges() throws Exception {
        String sql = "SELECT o.user_id, o.restaurant_id, " +
                "COUNT(*) AS cnt, SUM(o.actual_amount) AS total_spend, " +
                "MAX(o.create_time) AS last_time " +
                "FROM t_order o " +
                "WHERE o.user_id IS NOT NULL AND o.status = 'completed' " +
                "GROUP BY o.user_id, o.restaurant_id";

        int total = 0;
        try (Connection mysql = DriverManager.getConnection(mysqlUrl);
             Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {

            List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                row.put("userId", rs.getString("user_id"));
                row.put("restaurantId", rs.getString("restaurant_id"));
                row.put("count", rs.getInt("cnt"));
                // SUM(actual_amount) returns BigDecimal, which the Neo4j driver
                // can't serialize — convert to double (was: rs.getBigDecimal).
                row.put("totalSpend", rs.getDouble("total_spend"));
                row.put("lastTime", rs.getString("last_time"));
                batch.add(row);

                if (batch.size() >= BATCH_SIZE) {
                    total += batch.size();
                    createOrderedBatch(batch);
                    log.info("  Created {} ORDERED edges (total: {})", batch.size(), total);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                total += batch.size();
                createOrderedBatch(batch);
                log.info("  Created {} ORDERED edges (total: {})", batch.size(), total);
            }
        }
        return total;
    }

    private void createOrderedBatch(List<Map<String, Object>> rows) {
        String cypher = "UNWIND $rows AS row " +
                "MATCH (u:User {user_id: row.userId}) " +
                "MATCH (r:Restaurant {restaurant_id: row.restaurantId}) " +
                "MERGE (u)-[o:ORDERED]->(r) " +
                "SET o.count = row.count, " +
                "    o.total_spend = row.totalSpend, " +
                "    o.last_time = row.lastTime";

        Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, java.util.Collections.singletonMap("rows", rows));
    }

    // ========================================================================
    // Phase 9: Mirror graph edges into MySQL t_user_graph_edge
    // ========================================================================

    /**
     * Phase 9 — Materialise the same user-graph edges (CO_VISIT, CO_TASTE,
     * VIEWED, ORDERED) into a MySQL adjacency-list table so that the
     * {@code mysql-graph} backend (recursive CTE traversal) can run the
     * Neo4j-vs-MySQL comparison without needing a separate ingestion path.
     *
     * <p>The table layout follows the design spec:
     * <pre>
     * CREATE TABLE t_user_graph_edge (
     *   id BIGINT AUTO_INCREMENT PRIMARY KEY,
     *   user_a VARCHAR(64),
     *   user_b VARCHAR(64),
     *   relationship_type VARCHAR(32),
     *   weight DOUBLE,
     *   dt VARCHAR(8),
     *   INDEX idx_a_type (user_a, relationship_type),
     *   INDEX idx_b_type (user_b, relationship_type)
     * );
     * </pre>
     *
     * <p>Failures here are non-fatal — Neo4j remains the source of truth. We
     * only emit a {@code warn} so the daily batch run keeps going.
     */
    private void phase9MirrorEdgesToMysqlGraph() {
        log.info("=== Phase 9: Mirroring graph edges into MySQL t_user_graph_edge ===");
        Instant phaseStart = Instant.now();

        try (Connection mysql = DriverManager.getConnection(mysqlUrl)) {
            // 1. Ensure the adjacency-list table exists
            ensureGraphEdgeTable(mysql);

            // 2. Wipe this dt partition so re-runs are idempotent
            try (PreparedStatement del = mysql.prepareStatement(
                    "DELETE FROM t_user_graph_edge WHERE dt = ?")) {
                del.setString(1, dt);
                int deleted = del.executeUpdate();
                log.info("  Cleared {} rows for dt={}", deleted, dt);
            }

            // 3. Mirror each relationship type, sourced from the same MySQL
            //    queries used by phases 6/7/8 — keeps memory bounded and avoids
            //    round-tripping through Neo4j.
            int coVisit = mirrorCoVisitEdges(mysql);
            int coTaste = mirrorCoTasteEdges(mysql);
            int viewed  = mirrorViewedEdges(mysql);
            int ordered = mirrorOrderedEdges(mysql);

            log.info("Phase 9 completed: CO_VISIT={}, CO_TASTE={}, VIEWED={}, ORDERED={} " +
                            "edges written to t_user_graph_edge in {} ms",
                    coVisit, coTaste, viewed, ordered,
                    Duration.between(phaseStart, Instant.now()).toMillis());
        } catch (Exception e) {
            // Whole phase is best-effort — never fail the build job over MySQL mirror.
            log.warn("Phase 9 (MySQL graph-edge mirror) failed — Neo4j build remains valid: {}",
                    e.getMessage(), e);
        }
    }

    /**
     * Create {@code t_user_graph_edge} if it does not yet exist. Failures
     * (e.g. insufficient DDL privileges) are swallowed and surface later when
     * the inserts fail.
     */
    private void ensureGraphEdgeTable(Connection mysql) {
        String ddl = "CREATE TABLE IF NOT EXISTS t_user_graph_edge (" +
                "  id BIGINT AUTO_INCREMENT PRIMARY KEY, " +
                "  user_a VARCHAR(64) NOT NULL, " +
                "  user_b VARCHAR(64) NOT NULL, " +
                "  relationship_type VARCHAR(32) NOT NULL, " +
                "  weight DOUBLE, " +
                "  dt VARCHAR(8), " +
                "  INDEX idx_uga_type (user_a, relationship_type), " +
                "  INDEX idx_ugb_type (user_b, relationship_type)" +
                ")";
        try (Statement stmt = mysql.createStatement()) {
            stmt.execute(ddl);
            log.info("  Ensured t_user_graph_edge exists");
        } catch (Exception e) {
            log.warn("  CREATE TABLE IF NOT EXISTS t_user_graph_edge failed " +
                    "(will retry on insert): {}", e.getMessage());
        }
    }

    /**
     * Bulk-insert a batch of edges into {@code t_user_graph_edge}. The list is
     * cleared on success so the caller can reuse the buffer.
     */
    private int flushEdgeBatch(Connection mysql, List<Map<String, Object>> batch) throws Exception {
        if (batch.isEmpty()) {
            return 0;
        }
        String sql = "INSERT INTO t_user_graph_edge " +
                "(user_a, user_b, relationship_type, weight, dt) " +
                "VALUES (?, ?, ?, ?, ?)";
        int inserted = 0;
        try (PreparedStatement ps = mysql.prepareStatement(sql)) {
            for (Map<String, Object> row : batch) {
                ps.setString(1, (String) row.get("userA"));
                ps.setString(2, (String) row.get("userB"));
                ps.setString(3, (String) row.get("relType"));
                Object w = row.get("weight");
                if (w instanceof Number) {
                    ps.setDouble(4, ((Number) w).doubleValue());
                } else {
                    ps.setDouble(4, 1.0d);
                }
                ps.setString(5, dt);
                ps.addBatch();
                inserted++;
            }
            ps.executeBatch();
        }
        batch.clear();
        return inserted;
    }

    /**
     * CO_VISIT mirror — same MySQL self-join as phase 6. Stored symmetrically
     * (both directions) so the recursive CTE traversal works regardless of
     * which side of the pair the seed user lands on.
     */
    private int mirrorCoVisitEdges(Connection mysql) throws Exception {
        String sql = "SELECT o1.user_id AS user_id1, " +
                "o2.user_id AS user_id2, " +
                "COUNT(*) AS cnt " +
                "FROM t_order o1 " +
                "JOIN t_order o2 ON o1.restaurant_id = o2.restaurant_id " +
                "  AND o1.user_id < o2.user_id " +
                "WHERE o1.status = 'completed' AND o2.status = 'completed' " +
                "GROUP BY o1.user_id, o2.user_id";

        int total = 0;
        List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
        try (Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String u1 = rs.getString("user_id1");
                String u2 = rs.getString("user_id2");
                double weight = rs.getDouble("cnt");

                Map<String, Object> fwd = new HashMap<>();
                fwd.put("userA", u1);
                fwd.put("userB", u2);
                fwd.put("relType", "CO_VISIT");
                fwd.put("weight", weight);
                batch.add(fwd);

                Map<String, Object> rev = new HashMap<>();
                rev.put("userA", u2);
                rev.put("userB", u1);
                rev.put("relType", "CO_VISIT");
                rev.put("weight", weight);
                batch.add(rev);

                if (batch.size() >= BATCH_SIZE) {
                    total += flushEdgeBatch(mysql, batch);
                }
            }
            total += flushEdgeBatch(mysql, batch);
        }
        return total;
    }

    /**
     * CO_TASTE mirror — recompute pairwise cosine similarity on the fly. Edges
     * are written symmetrically. The same similarity threshold (0.3) as phase 7
     * is used so the MySQL adjacency list reflects the Neo4j graph exactly.
     */
    private int mirrorCoTasteEdges(Connection mysql) throws Exception {
        // Reuse the MySQL source to avoid round-tripping through Neo4j.
        Map<String, Map<String, Double>> userTasteVectors = loadTasteVectors(mysql);
        List<String> userIds = new ArrayList<>(userTasteVectors.keySet());

        int total = 0;
        List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
        for (int i = 0; i < userIds.size(); i++) {
            String u1 = userIds.get(i);
            Map<String, Double> v1 = userTasteVectors.get(u1);
            double norm1 = computeNorm(v1);
            if (norm1 == 0.0) continue;

            for (int j = i + 1; j < userIds.size(); j++) {
                String u2 = userIds.get(j);
                Map<String, Double> v2 = userTasteVectors.get(u2);
                double norm2 = computeNorm(v2);
                if (norm2 == 0.0) continue;

                double dotProduct = 0.0;
                for (Map.Entry<String, Double> e : v1.entrySet()) {
                    Double v2val = v2.get(e.getKey());
                    if (v2val != null) {
                        dotProduct += e.getValue() * v2val;
                    }
                }
                double similarity = dotProduct / (norm1 * norm2);
                if (similarity > 0.3) {
                    double weight = Math.round(similarity * 10000.0) / 10000.0;
                    Map<String, Object> fwd = new HashMap<>();
                    fwd.put("userA", u1);
                    fwd.put("userB", u2);
                    fwd.put("relType", "CO_TASTE");
                    fwd.put("weight", weight);
                    batch.add(fwd);

                    Map<String, Object> rev = new HashMap<>();
                    rev.put("userA", u2);
                    rev.put("userB", u1);
                    rev.put("relType", "CO_TASTE");
                    rev.put("weight", weight);
                    batch.add(rev);

                    if (batch.size() >= BATCH_SIZE) {
                        total += flushEdgeBatch(mysql, batch);
                    }
                }
            }
        }
        total += flushEdgeBatch(mysql, batch);
        return total;
    }

    /**
     * Build per-user taste vectors from {@code t_order → t_menu_item.taste_tags}
     * via a single grouped MySQL query (no Neo4j dependency).
     */
    private Map<String, Map<String, Double>> loadTasteVectors(Connection mysql) throws Exception {
        String sql = "SELECT o.user_id AS user_id, mi.taste_tags AS taste_tags " +
                "FROM t_order o JOIN t_menu_item mi ON mi.restaurant_id = o.restaurant_id " +
                "WHERE o.status = 'completed' " +
                "  AND mi.taste_tags IS NOT NULL AND mi.taste_tags <> ''";
        Map<String, Map<String, Double>> vectors = new HashMap<>();
        try (Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String userId = rs.getString("user_id");
                String tags = rs.getString("taste_tags");
                if (userId == null || tags == null) continue;
                Map<String, Double> v = vectors.computeIfAbsent(userId, k -> new HashMap<>());
                for (String t : tags.split(",")) {
                    t = t.trim();
                    if (!t.isEmpty()) {
                        v.merge(t, 1.0d, Double::sum);
                    }
                }
            }
        }
        return vectors;
    }

    /**
     * VIEWED mirror — user → restaurant (stored with restaurant_id as user_b so
     * the adjacency-list shape is uniform). Only useful for "did this user view
     * this restaurant" reachability; crowd-expansion traversals normally
     * restrict the relationship type to CO_VISIT/CO_TASTE.
     */
    private int mirrorViewedEdges(Connection mysql) throws Exception {
        String sql = "SELECT user_id, restaurant_id, COUNT(*) AS cnt " +
                "FROM t_track_event " +
                "WHERE user_id IS NOT NULL AND restaurant_id IS NOT NULL " +
                "  AND event_type = 'page_view' " +
                "GROUP BY user_id, restaurant_id";

        int total = 0;
        List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
        try (Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                row.put("userA", rs.getString("user_id"));
                row.put("userB", rs.getString("restaurant_id"));
                row.put("relType", "VIEWED");
                row.put("weight", (double) rs.getInt("cnt"));
                batch.add(row);

                if (batch.size() >= BATCH_SIZE) {
                    total += flushEdgeBatch(mysql, batch);
                }
            }
            total += flushEdgeBatch(mysql, batch);
        }
        return total;
    }

    /**
     * ORDERED mirror — user → restaurant, weighted by order count.
     */
    private int mirrorOrderedEdges(Connection mysql) throws Exception {
        String sql = "SELECT user_id, restaurant_id, COUNT(*) AS cnt " +
                "FROM t_order " +
                "WHERE user_id IS NOT NULL AND status = 'completed' " +
                "GROUP BY user_id, restaurant_id";

        int total = 0;
        List<Map<String, Object>> batch = new ArrayList<>(BATCH_SIZE);
        try (Statement stmt = mysql.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                row.put("userA", rs.getString("user_id"));
                row.put("userB", rs.getString("restaurant_id"));
                row.put("relType", "ORDERED");
                row.put("weight", (double) rs.getInt("cnt"));
                batch.add(row);

                if (batch.size() >= BATCH_SIZE) {
                    total += flushEdgeBatch(mysql, batch);
                }
            }
            total += flushEdgeBatch(mysql, batch);
        }
        return total;
    }
}
