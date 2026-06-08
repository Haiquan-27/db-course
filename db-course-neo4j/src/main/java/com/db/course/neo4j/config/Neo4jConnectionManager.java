package com.db.course.neo4j.config;

import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.TransactionCallback;
import org.neo4j.driver.TransactionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Utility manager for Neo4j Java Driver lifecycle and common query execution.
 *
 * <p>Provides factory methods for creating and closing a {@link Driver} instance,
 * and convenience wrappers for executing Cypher queries within managed sessions
 * and transactions. All query methods handle resource cleanup and logging.
 *
 * <p>Uses Neo4j Java Driver 5.x API: {@link TransactionCallback} and {@link TransactionContext}.
 */
public final class Neo4jConnectionManager {

    private static final Logger log = LoggerFactory.getLogger(Neo4jConnectionManager.class);

    private Neo4jConnectionManager() {
        // utility class
    }

    /**
     * Create a Neo4j Driver with basic authentication.
     *
     * @param uri      bolt URI (e.g. bolt://localhost:7687)
     * @param username Neo4j user name
     * @param password Neo4j password
     * @return a new Driver instance (caller must close)
     */
    public static Driver createDriver(String uri, String username, String password) {
        log.info("Creating Neo4j driver for URI: {}", uri);
        Driver driver = GraphDatabase.driver(uri, AuthTokens.basic(username, password));
        try {
            driver.verifyConnectivity();
            log.info("Neo4j connectivity verified successfully");
        } catch (Exception e) {
            log.warn("Neo4j connectivity check failed: {}", e.getMessage());
        }
        return driver;
    }

    /**
     * Close a Neo4j Driver and its connection pool.
     */
    public static void closeDriver(Driver driver) {
        if (driver != null) {
            try {
                driver.close();
                log.info("Neo4j driver closed successfully");
            } catch (Exception e) {
                log.error("Error closing Neo4j driver: {}", e.getMessage(), e);
            }
        }
    }

    /**
     * Open a session, execute a unit of work within a write transaction, and commit.
     *
     * @param driver the Neo4j Driver
     * @param work   transactional work to execute (receives {@link TransactionContext})
     * @param <T>    result type
     * @return result of the work
     */
    public static <T> T executeInTransaction(Driver driver, TransactionCallback<T> work) {
        try (Session session = driver.session(SessionConfig.forDatabase("neo4j"))) {
            return session.executeWrite(work);
        }
    }

    /**
     * Execute a read-only Cypher query and return the list of records.
     *
     * @param driver  the Neo4j Driver
     * @param cypher  Cypher query string
     * @param params  query parameters map
     * @return list of result records
     */
    public static List<Record> executeQuery(Driver driver, String cypher, Map<String, Object> params) {
        try (Session session = driver.session(SessionConfig.forDatabase("neo4j"))) {
            return session.executeRead(tx -> {
                Result result = tx.run(cypher, params);
                return result.list();
            });
        }
    }

    /**
     * Execute a write Cypher query (no result records expected).
     *
     * @param driver the Neo4j Driver
     * @param cypher Cypher query string
     * @param params query parameters map
     */
    public static void executeWrite(Driver driver, String cypher, Map<String, Object> params) {
        try (Session session = driver.session(SessionConfig.forDatabase("neo4j"))) {
            session.executeWrite(tx -> {
                tx.run(cypher, params);
                return null;
            });
        }
    }

    /**
     * Execute a Cypher query within a transaction context managed by the caller.
     *
     * @param tx     the active transaction context
     * @param cypher Cypher query string
     * @param params query parameters map
     * @return query Result
     */
    public static Result runInTransaction(TransactionContext tx, String cypher, Map<String, Object> params) {
        return tx.run(cypher, params);
    }

    /**
     * Run a batch of Cypher statements in a single write transaction.
     *
     * @param driver   the Neo4j Driver
     * @param batchOps list of (cypher, params) pairs to execute sequentially
     */
    public static void executeBatch(Driver driver, List<BatchOperation> batchOps) {
        try (Session session = driver.session(SessionConfig.forDatabase("neo4j"))) {
            session.executeWrite(tx -> {
                for (BatchOperation op : batchOps) {
                    tx.run(op.cypher, op.params);
                }
                return null;
            });
        }
    }

    /**
     * Execute a consumer that receives a TransactionContext within a write session.
     *
     * @param driver   the Neo4j Driver
     * @param consumer consumer that receives a {@link TransactionContext}
     */
    public static void executeWithTransaction(Driver driver, Consumer<TransactionContext> consumer) {
        try (Session session = driver.session(SessionConfig.forDatabase("neo4j"))) {
            session.executeWrite(tx -> {
                consumer.accept(tx);
                return null;
            });
        }
    }

    /**
     * Simple holder for a Cypher query and its parameters.
     */
    public static final class BatchOperation {
        private final String cypher;
        private final Map<String, Object> params;

        public BatchOperation(String cypher, Map<String, Object> params) {
            this.cypher = cypher;
            this.params = params;
        }

        public String cypher() {
            return cypher;
        }

        public Map<String, Object> params() {
            return params;
        }
    }
}
