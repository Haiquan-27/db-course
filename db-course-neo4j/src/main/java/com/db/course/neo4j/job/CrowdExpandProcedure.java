package com.db.course.neo4j.job;

import com.db.course.neo4j.config.Neo4jConnectionManager;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * CrowdExpandProcedure — Expand a seed crowd packet using Neo4j graph traversal.
 *
 * <p>Reads seed user IDs from HBase, runs Cypher traversal queries to discover
 * similar users via CO_VISIT / CO_TASTE relationships, deduplicates results,
 * and writes the expanded crowd back to HBase under a new crowd_id.
 *
 * <p>This procedure is invoked by DolphinScheduler as a SHELL task or triggered
 * via the GraphController REST API.
 *
 * <p>Usage:
 * <pre>
 * java -cp neo4j-graph-build.jar com.db.course.neo4j.job.CrowdExpandProcedure \
 *   crowd_dinner_spicy_20260605_a3f2 \
 *   2 \
 *   co_visit \
 *   500000 \
 *   crowd_expand_co_visit_20260605_b7e1 \
 *   --hbase-table crowd:crowd_packet \
 *   --neo4j-uri bolt://localhost:7687 \
 *   --neo4j-user neo4j \
 *   --neo4j-password neo4j
 * </pre>
 */
public class CrowdExpandProcedure {

    private static final Logger log = LoggerFactory.getLogger(CrowdExpandProcedure.class);

    private static final byte[] COLUMN_FAMILY = Bytes.toBytes("cf");
    private static final byte[] QUALIFIER_DEVICE_ID = Bytes.toBytes("device_id");
    private static final byte[] QUALIFIER_TAGS = Bytes.toBytes("tags");
    private static final byte[] QUALIFIER_ADD_TIME = Bytes.toBytes("add_time");

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final String crowdId;
    private final int depth;
    private final String expandType;
    private final int limit;
    private final String outputCrowdId;
    private final String hbaseTable;
    private final String hbaseZkQuorum;
    private final String neo4jUri;
    private final String neo4jUser;
    private final String neo4jPassword;

    private Driver neo4jDriver;
    private Connection hbaseConnection;

    public CrowdExpandProcedure(String crowdId, int depth, String expandType, int limit,
                                String outputCrowdId, String hbaseTable, String hbaseZkQuorum,
                                String neo4jUri, String neo4jUser, String neo4jPassword) {
        this.crowdId = crowdId;
        this.depth = depth;
        this.expandType = expandType;
        this.limit = limit;
        this.outputCrowdId = outputCrowdId;
        this.hbaseTable = hbaseTable;
        this.hbaseZkQuorum = hbaseZkQuorum;
        this.neo4jUri = neo4jUri;
        this.neo4jUser = neo4jUser;
        this.neo4jPassword = neo4jPassword;
    }

    // ========================================================================
    // Main entry point
    // ========================================================================

    public static void main(String[] args) {
        log.info("=== CrowdExpandProcedure started ===");

        if (args.length < 5) {
            System.err.println("Usage: CrowdExpandProcedure <crowdId> <depth> <expandType> <limit> <outputCrowdId> "
                    + "[--hbase-table <table>] [--hbase-zk-quorum <quorum>] [--neo4j-uri <uri>] [--neo4j-user <user>] [--neo4j-password <pass>]");
            System.exit(1);
        }

        String crowdId = args[0];
        int depth = Integer.parseInt(args[1]);
        String expandType = args[2];
        int limit = Integer.parseInt(args[3]);
        String outputCrowdId = args[4];

        String hbaseTable = parseNamedArg(args, "--hbase-table", "crowd:crowd_packet");
        String hbaseZkQuorum = parseNamedArg(args, "--hbase-zk-quorum", "localhost");
        String neo4jUri = parseNamedArg(args, "--neo4j-uri", "bolt://localhost:7687");
        String neo4jUser = parseNamedArg(args, "--neo4j-user", "neo4j");
        String neo4jPassword = parseNamedArg(args, "--neo4j-password", "neo4j");

        log.info("Arguments: crowdId={}, depth={}, expandType={}, limit={}, outputCrowdId={}",
                crowdId, depth, expandType, limit, outputCrowdId);
        log.info("HBase table={}, ZK quorum={}, Neo4j URI={}", hbaseTable, hbaseZkQuorum, neo4jUri);

        CrowdExpandProcedure proc = new CrowdExpandProcedure(
                crowdId, depth, expandType, limit, outputCrowdId,
                hbaseTable, hbaseZkQuorum, neo4jUri, neo4jUser, neo4jPassword);

        try {
            proc.run();
            log.info("=== CrowdExpandProcedure completed successfully ===");
            System.exit(0);
        } catch (Exception e) {
            log.error("CrowdExpandProcedure failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }

    private static String parseNamedArg(String[] args, String key, String defaultValue) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(key)) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }

    // ========================================================================
    // Orchestrator
    // ========================================================================

    public void run() throws Exception {
        Instant startTime = Instant.now();

        // Initialise connections
        this.neo4jDriver = Neo4jConnectionManager.createDriver(neo4jUri, neo4jUser, neo4jPassword);
        this.hbaseConnection = createHBaseConnection();

        try {
            // Step 1: Read seed users from HBase
            log.info("Step 1: Reading seed users from HBase, crowdId={}", crowdId);
            List<String> seedUsers = readSeedUsersFromHBase();
            Set<String> seedSet = new HashSet<>(seedUsers);
            log.info("  Found {} seed users", seedUsers.size());

            if (seedUsers.isEmpty()) {
                log.warn("No seed users found for crowdId={}. Nothing to expand.", crowdId);
                return;
            }

            // Step 2: For each seed user, run Cypher traversal
            log.info("Step 2: Expanding seed users via Neo4j graph traversal (type={}, depth={})", expandType, depth);
            Set<String> expandedSet = expandUsersViaNeo4j(seedUsers, seedSet);

            // Step 3: Deduplicate and limit
            log.info("Step 3: Deduplicating expanded users");
            List<String> expandedUsers = new ArrayList<>(expandedSet);
            if (expandedUsers.size() > limit) {
                expandedUsers = expandedUsers.subList(0, limit);
            }
            log.info("  Expanded to {} unique users (limited to {})", expandedSet.size(), expandedUsers.size());

            // Step 4: Write expanded users to HBase
            log.info("Step 4: Writing expanded users to HBase, outputCrowdId={}", outputCrowdId);
            writeExpandedUsersToHBase(expandedUsers);

            // Step 5: Log metrics
            long elapsedMs = Duration.between(startTime, Instant.now()).toMillis();
            double ratio = seedUsers.isEmpty() ? 0.0 : (double) expandedUsers.size() / seedUsers.size();

            log.info("=== Expansion Metrics ===");
            log.info("  Seed count:        {}", seedUsers.size());
            log.info("  Expanded count:    {}", expandedUsers.size());
            log.info("  Expansion ratio:   {:.2f}", ratio);
            log.info("  Elapsed time:      {} ms", elapsedMs);
            log.info("  Output crowd ID:   {}", outputCrowdId);

        } finally {
            // Cleanup
            if (hbaseConnection != null) {
                try {
                    hbaseConnection.close();
                    log.info("HBase connection closed");
                } catch (IOException e) {
                    log.warn("Error closing HBase connection: {}", e.getMessage());
                }
            }
            Neo4jConnectionManager.closeDriver(neo4jDriver);
        }
    }

    // ========================================================================
    // Step 1: Read seed users from HBase
    // ========================================================================

    private List<String> readSeedUsersFromHBase() throws IOException {
        String reversed = reverseCrowdId(crowdId);
        byte[] startRow = Bytes.toBytes(reversed + " ");
        byte[] endRow = Bytes.toBytes(reversed + " ÿ");

        List<String> userIds = new ArrayList<>();
        TableName tn = parseTableName(hbaseTable);

        try (Table table = hbaseConnection.getTable(tn);
             ResultScanner scanner = table.getScanner(new Scan()
                     .withStartRow(startRow)
                     .withStopRow(endRow)
                     .addFamily(COLUMN_FAMILY))) {

            for (Result result : scanner) {
                String userId = extractUserIdFromRowKey(result.getRow(), crowdId);
                if (userId != null) {
                    userIds.add(userId);
                }
            }
        }

        return userIds;
    }

    // ========================================================================
    // Step 2: Expand via Neo4j graph traversal
    // ========================================================================

    private Set<String> expandUsersViaNeo4j(List<String> seedUsers, Set<String> seedSet) {
        Set<String> allExpanded = new HashSet<>();
        int batchProcessed = 0;

        // Determine relationship types for Cypher pattern
        String relPattern = buildRelationshipPattern(expandType);

        // Process seeds in batches to manage Neo4j transaction sizes
        int batchSize = Math.min(500, seedUsers.size());
        for (int i = 0; i < seedUsers.size(); i += batchSize) {
            int end = Math.min(i + batchSize, seedUsers.size());
            List<String> batch = seedUsers.subList(i, end);

            for (String seedId : batch) {
                try {
                    List<String> similar = expandSingleUser(seedId, seedSet, relPattern, limit - allExpanded.size());
                    allExpanded.addAll(similar);

                    if (allExpanded.size() >= limit) {
                        log.info("  Reached limit of {} expanded users, stopping expansion", limit);
                        break;
                    }
                } catch (Exception e) {
                    log.warn("  Failed to expand user {}: {}", seedId, e.getMessage());
                }
            }

            batchProcessed += batch.size();
            log.info("  Processed {}/{} seed users, expanded to {} unique users so far",
                    batchProcessed, seedUsers.size(), allExpanded.size());

            if (allExpanded.size() >= limit) {
                break;
            }
        }

        return allExpanded;
    }

    /**
     * Build the Cypher relationship path pattern based on expand type.
     */
    private String buildRelationshipPattern(String expandType) {
        switch (expandType.toLowerCase()) {
            case "co_visit":
                return "[:CO_VISIT*1.." + depth + "]";
            case "co_taste":
                return "[:CO_TASTE*1.." + depth + "]";
            case "both":
                return "[:CO_VISIT|CO_TASTE*1.." + depth + "]";
            default:
                log.warn("Unknown expandType '{}', defaulting to CO_VISIT", expandType);
                return "[:CO_VISIT*1.." + depth + "]";
        }
    }

    /**
     * Run Cypher traversal for a single seed user.
     */
    private List<String> expandSingleUser(String seedId, Set<String> seedSet,
                                          String relPattern, int remainingLimit) {
        if (remainingLimit <= 0) {
            return java.util.Arrays.asList();
        }

        String cypher = "MATCH (u:User {user_id: $seedId})-" + relPattern + "-(similar:User) " +
                "WHERE NOT similar.user_id IN $seedSet " +
                "RETURN DISTINCT similar.user_id AS userId " +
                "LIMIT $limit";

        Map<String, Object> params = new java.util.HashMap<>();
        params.put("seedId", seedId);
        params.put("seedSet", new ArrayList<>(seedSet));
        params.put("limit", remainingLimit);

        try (Session session = neo4jDriver.session(SessionConfig.forDatabase("neo4j"))) {
            return session.readTransaction(tx -> {
                org.neo4j.driver.Result result = tx.run(cypher, params);
                List<String> similarIds = new ArrayList<>();
                while (result.hasNext()) {
                    Record rec = result.next();
                    similarIds.add(rec.get("userId").asString());
                }
                return similarIds;
            });
        }
    }

    // ========================================================================
    // Step 4: Write expanded users to HBase
    // ========================================================================

    private void writeExpandedUsersToHBase(List<String> expandedUsers) throws IOException {
        if (expandedUsers.isEmpty()) {
            log.warn("No expanded users to write to HBase");
            return;
        }

        TableName tn = parseTableName(hbaseTable);
        ensureTableExists(tn);

        String nowStr = LocalDateTime.now().format(TIME_FMT);
        String reversedOutput = reverseCrowdId(outputCrowdId);

        try (Table table = hbaseConnection.getTable(tn)) {
            List<Put> puts = new ArrayList<>(expandedUsers.size());

            for (String userId : expandedUsers) {
                byte[] rowKey = Bytes.toBytes(reversedOutput + " " + userId);
                Put put = new Put(rowKey);
                put.addColumn(COLUMN_FAMILY, QUALIFIER_ADD_TIME, Bytes.toBytes(nowStr));
                put.addColumn(COLUMN_FAMILY, QUALIFIER_TAGS, Bytes.toBytes("[\"graph_expanded\"]"));
                // device_id can be populated later or left empty
                put.addColumn(COLUMN_FAMILY, QUALIFIER_DEVICE_ID, Bytes.toBytes(""));
                puts.add(put);
            }

            // Bulk Put — batch in chunks to avoid overwhelming HBase
            int batchSize = 5000;
            for (int i = 0; i < puts.size(); i += batchSize) {
                int end = Math.min(i + batchSize, puts.size());
                table.put(puts.subList(i, end));
                log.debug("  Written {}/{} rows to HBase", end, puts.size());
            }

            log.info("  Successfully wrote {} expanded users to HBase table '{}'",
                    expandedUsers.size(), hbaseTable);
        }
    }

    /**
     * Ensure the target HBase table exists, creating it if necessary.
     */
    private void ensureTableExists(TableName tn) throws IOException {
        try (Admin admin = hbaseConnection.getAdmin()) {
            if (!admin.tableExists(tn)) {
                log.info("  HBase table '{}' does not exist, creating it", tn);
                admin.createTable(
                        org.apache.hadoop.hbase.client.TableDescriptorBuilder.newBuilder(tn)
                                .setColumnFamily(
                                        org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder
                                                .newBuilder(COLUMN_FAMILY)
                                                .setCompressionType(
                                                        org.apache.hadoop.hbase.io.compress.Compression.Algorithm.SNAPPY)
                                                .build())
                                .build());
                log.info("  Created HBase table '{}' with column family 'cf'", tn);
            }
        }
    }

    // ========================================================================
    // Connection helpers
    // ========================================================================

    private Connection createHBaseConnection() throws IOException {
        Configuration conf = new Configuration();
        conf.set("hbase.zookeeper.quorum", hbaseZkQuorum);
        conf.set("hbase.client.retries.number", "3");
        conf.set("hbase.rpc.timeout", "10000");
        conf.set("hbase.client.operation.timeout", "10000");
        conf.set("hbase.client.scanner.timeout.period", "30000");
        return ConnectionFactory.createConnection(conf);
    }

    /**
     * Parse a table name string in the form "namespace:table" or just "table".
     */
    private TableName parseTableName(String tableStr) {
        if (tableStr.contains(":")) {
            String[] parts = tableStr.split(":", 2);
            return TableName.valueOf(parts[0], parts[1]);
        }
        return TableName.valueOf(tableStr);
    }

    // ========================================================================
    // Row key helpers
    // ========================================================================

    /**
     * Reverse a crowd ID string for HBase row key prefix scanning.
     * e.g. "crowd_dinner_spicy_20260605_a3f2" -> "2f3a_50606202_ycips_rennid_dworc"
     */
    static String reverseCrowdId(String crowdId) {
        return new StringBuilder(crowdId).reverse().toString();
    }

    /**
     * Extract the user ID portion from an HBase row key.
     * Row key format: reversed(crowd_id) + '\x00' + user_id
     */
    private String extractUserIdFromRowKey(byte[] rowKeyBytes, String expectedCrowdId) {
        String rowKey = Bytes.toString(rowKeyBytes);
        String reversed = reverseCrowdId(expectedCrowdId);
        String prefix = reversed + " ";
        if (rowKey.startsWith(prefix)) {
            return rowKey.substring(prefix.length());
        }
        return null;
    }
}
