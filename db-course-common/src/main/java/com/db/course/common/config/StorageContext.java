package com.db.course.common.config;

/**
 * ThreadLocal-based context for tracking the active storage backend and
 * measuring operation latency during a request lifecycle.
 * <p>
 * Used by StorageBenchmarkInterceptor to record which backend served
 * each request and how long it took, then attached to the API response
 * for benchmarking visibility.
 */
public final class StorageContext {

    private static final ThreadLocal<String> BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<Long> START_TIME_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> DINING_CACHE_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> CROWD_BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> GRAPH_BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> AD_BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> TARGETING_BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> STUDENT_ID_HOLDER = new ThreadLocal<>();

    private StorageContext() {
        // utility class
    }

    // ===== 原 backend / timer（保留，crowd benchmark 仍用） =====

    /**
     * Set the active storage backend for the current thread.
     *
     * @param backend the backend identifier (e.g. "hbase", "mysql", "neo4j")
     */
    public static void setBackend(String backend) {
        BACKEND_HOLDER.set(backend);
    }

    /**
     * Get the active storage backend for the current thread.
     *
     * @return the backend identifier, or null if not set
     */
    public static String getBackend() {
        return BACKEND_HOLDER.get();
    }

    /**
     * Start a latency timer for the current operation.
     * Records the current system nanoTime.
     */
    public static void startTimer() {
        START_TIME_HOLDER.set(System.nanoTime());
    }

    /**
     * Stop the latency timer and return elapsed milliseconds.
     *
     * @return elapsed time in milliseconds, or -1 if no timer was started
     */
    public static long stopTimer() {
        Long startTime = START_TIME_HOLDER.get();
        if (startTime == null) {
            return -1L;
        }
        long elapsed = (System.nanoTime() - startTime) / 1_000_000L;
        START_TIME_HOLDER.remove();
        return elapsed;
    }

    /**
     * Get the current elapsed time without stopping the timer.
     *
     * @return elapsed time in milliseconds, or -1 if no timer was started
     */
    public static long peekElapsed() {
        Long startTime = START_TIME_HOLDER.get();
        if (startTime == null) {
            return -1L;
        }
        return (System.nanoTime() - startTime) / 1_000_000L;
    }

    // ===== 新维度 =====

    public static void setDiningCache(String v) { DINING_CACHE_HOLDER.set(v); }
    public static String getDiningCache() { return DINING_CACHE_HOLDER.get(); }

    public static void setCrowdBackend(String v) { CROWD_BACKEND_HOLDER.set(v); }
    public static String getCrowdBackend() { return CROWD_BACKEND_HOLDER.get(); }

    public static void setGraphBackend(String v) { GRAPH_BACKEND_HOLDER.set(v); }
    public static String getGraphBackend() { return GRAPH_BACKEND_HOLDER.get(); }

    public static void setAdBackend(String v) { AD_BACKEND_HOLDER.set(v); }
    public static String getAdBackend() { return AD_BACKEND_HOLDER.get(); }

    /** 定向投放策略:polyglot(HBase+Neo4j+Mongo) 或 mysql(全 MySQL)。 */
    public static void setTargetingBackend(String v) { TARGETING_BACKEND_HOLDER.set(v); }
    public static String getTargetingBackend() { return TARGETING_BACKEND_HOLDER.get(); }

    public static void setStudentId(String v) { STUDENT_ID_HOLDER.set(v); }
    public static String getStudentId() { return STUDENT_ID_HOLDER.get(); }

    /**
     * Clear all ThreadLocal state for the current thread.
     * Should be called in a finally block or afterCompletion to prevent memory leaks.
     */
    public static void clear() {
        BACKEND_HOLDER.remove();
        START_TIME_HOLDER.remove();
        DINING_CACHE_HOLDER.remove();
        CROWD_BACKEND_HOLDER.remove();
        GRAPH_BACKEND_HOLDER.remove();
        AD_BACKEND_HOLDER.remove();
        TARGETING_BACKEND_HOLDER.remove();
        STUDENT_ID_HOLDER.remove();
    }
}
