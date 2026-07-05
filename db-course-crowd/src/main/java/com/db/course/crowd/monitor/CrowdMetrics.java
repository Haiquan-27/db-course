package com.db.course.crowd.monitor;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom Micrometer metrics for the Crowd Packet platform (System B).
 * Exposes business metrics to Prometheus via /actuator/prometheus.
 *
 * Key metrics:
 * - crowd_query_duration_seconds: Timer for crowd query operations (tags: backend, operation)
 * - crowd_export_duration_seconds: Timer for crowd export operations (tags: backend)
 * - crowd_export_total: Counter for total exports (tags: format)
 * - crowd_cache_hit_ratio: Derived gauge for Redis cache hit rate
 * - active_users: Gauge for real-time active users from Redis HyperLogLog
 */
@Slf4j
@Component
public class CrowdMetrics {

    private final MeterRegistry meterRegistry;

    // --- Timers ---
    private final Timer queryDurationTimer;
    private final Timer exportDurationTimer;

    // --- Counters ---
    private final Counter exportTotalCounter;

    // --- Gauges ---
    private final AtomicLong activeUsersGauge;
    private final AtomicLong crowdCountGauge;
    private final AtomicLong cacheHitsGauge;
    private final AtomicLong cacheMissesGauge;

    public CrowdMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Timer: crowd query latency by backend and operation
        // label keys 必须与 recordQuery 一致 [component, backend, operation]（Prometheus 一致性）
        this.queryDurationTimer = Timer.builder("crowd_query_duration_seconds")
                .description("Duration of crowd packet query operations")
                .tag("component", "crowd-api")
                .tag("backend", "none")
                .tag("operation", "none")
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);

        // Timer: crowd export latency by backend
        this.exportDurationTimer = Timer.builder("crowd_export_duration_seconds")
                .description("Duration of crowd packet export operations")
                .tag("component", "crowd-api")
                .tag("backend", "none")
                .tag("format", "none")
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);

        // Counter: total exports by format
        this.exportTotalCounter = Counter.builder("crowd_export_total")
                .description("Total number of crowd packet exports")
                .tag("component", "crowd-api")
                .tag("backend", "none")
                .tag("format", "none")
                .register(meterRegistry);

        // Gauges for real-time state
        this.activeUsersGauge = new AtomicLong(0);
        meterRegistry.gauge("crowd_active_users", activeUsersGauge);

        this.crowdCountGauge = new AtomicLong(0);
        meterRegistry.gauge("crowd_total_count", crowdCountGauge);

        this.cacheHitsGauge = new AtomicLong(0);
        this.cacheMissesGauge = new AtomicLong(0);
        meterRegistry.gauge("crowd_cache_hits", cacheHitsGauge);
        meterRegistry.gauge("crowd_cache_misses", cacheMissesGauge);
        meterRegistry.gauge("crowd_cache_hit_ratio", this, CrowdMetrics::getCacheHitRatio);
    }

    // ========== Query Metrics ==========

    /**
     * Record a crowd query operation with backend and operation tags.
     *
     * @param backend   storage backend (hbase, mysql)
     * @param operation query operation (get_crowd_by_id, list_crowd, export)
     * @param millis    duration in milliseconds
     */
    public void recordQuery(String backend, String operation, long millis) {
        Timer.builder("crowd_query_duration_seconds")
                .description("Duration of crowd packet query operations")
                .tag("component", "crowd-api")
                .tag("backend", backend)
                .tag("operation", operation)
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry)
                .record(millis, TimeUnit.MILLISECONDS);
    }

    /**
     * Start a query timer sample. Call stop() on the returned sample when done.
     */
    public Timer.Sample startQueryTimer() {
        return Timer.start(meterRegistry);
    }

    /**
     * Stop a query timer sample and record with tags.
     */
    public long stopQueryTimer(Timer.Sample sample, String backend, String operation) {
        return sample.stop(Timer.builder("crowd_query_duration_seconds")
                .tag("component", "crowd-api")
                .tag("backend", backend)
                .tag("operation", operation)
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry));
    }

    // ========== Export Metrics ==========

    /**
     * Record a crowd export operation.
     */
    public void recordExport(String backend, String format, long millis, int userCount) {
        Timer.builder("crowd_export_duration_seconds")
                .description("Duration of crowd packet export operations")
                .tag("component", "crowd-api")
                .tag("backend", backend)
                .tag("format", format)
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry)
                .record(millis, TimeUnit.MILLISECONDS);

        Counter.builder("crowd_export_total")
                .description("Total number of crowd packet exports")
                .tag("format", format)
                .tag("component", "crowd-api")
                .tag("backend", backend)
                .register(meterRegistry)
                .increment();

        Counter.builder("crowd_export_users_total")
                .description("Total users exported")
                .tag("format", format)
                .register(meterRegistry)
                .increment(userCount);
    }

    // ========== Cache Metrics ==========

    /**
     * Record a cache hit on Redis export cache.
     */
    public void recordCacheHit() {
        cacheHitsGauge.incrementAndGet();
    }

    /**
     * Record a cache miss on Redis export cache.
     */
    public void recordCacheMiss() {
        cacheMissesGauge.incrementAndGet();
    }

    private double getCacheHitRatio() {
        long hits = cacheHitsGauge.get();
        long total = hits + cacheMissesGauge.get();
        return total > 0 ? (double) hits / total : 0.0;
    }

    // ========== Active Users Gauge ==========

    /**
     * Update the active users gauge from Redis HyperLogLog estimate.
     */
    public void setActiveUsers(long count) {
        activeUsersGauge.set(count);
    }

    /**
     * Update the total crowd count gauge.
     */
    public void setCrowdCount(long count) {
        crowdCountGauge.set(count);
    }

    // ========== Graph Expansion Metrics ==========

    /**
     * Record a graph expansion operation.
     */
    public void recordGraphExpand(String expandType, int depth, long millis, int seedCount, int expandedCount) {
        Timer.builder("crowd_graph_expand_duration_seconds")
                .description("Duration of Neo4j/MySQL graph expansion operations")
                .tag("expand_type", expandType)
                .tag("depth", String.valueOf(depth))
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry)
                .record(millis, TimeUnit.MILLISECONDS);

        Counter.builder("crowd_graph_expand_total")
                .description("Total graph expansion operations")
                .tag("expand_type", expandType)
                .register(meterRegistry)
                .increment();

        meterRegistry.gauge("crowd_graph_expand_ratio",
                (double) expandedCount / Math.max(1, seedCount));
    }

    // ========== Benchmark Metrics ==========

    /**
     * Record a benchmark comparison between backends.
     */
    public void recordBenchmark(String crowdId, String backend, long millis, int resultCount) {
        Timer.builder("benchmark_query_duration_seconds")
                .description("Benchmark query duration per backend")
                .tag("component", "crowd-api")
                .tag("backend", backend)
                .tag("crowd_id", crowdId)
                .publishPercentileHistogram(true)
                .register(meterRegistry)
                .record(millis, TimeUnit.MILLISECONDS);
    }

    /**
     * Record a stress test iteration's latency. backend 是固定 8 种枚举值，
     * 不会引发 cardinality 爆炸（呼应既有审计 P0#5 的教训：不要把 crowdId/userId 当 tag）。
     *
     * @param backend    storage backend under stress
     * @param latencyMs  iteration latency in milliseconds
     */
    public void recordStressTest(String backend, long latencyMs) {
        try {
            Timer.builder("benchmark.stress.latency")  // Micrometer appends _seconds for Prometheus
                    .description("Stress test iteration latency")
                    .tag("component", "crowd-api")
                .tag("backend", backend)
                    .publishPercentileHistogram(true)
                    .publishPercentiles(0.5, 0.95, 0.99)
                    .register(meterRegistry)
                    .record(latencyMs, TimeUnit.MILLISECONDS);
            Counter.builder("benchmark.stress.total")
                    .description("Stress test iterations executed")
                    .tag("component", "crowd-api")
                .tag("backend", backend)
                    .register(meterRegistry)
                    .increment();
        } catch (Exception e) {
            log.debug("Failed to record stress metric: {}", e.getMessage());
        }
    }

    /**
     * 记一次广告计费事件(impression / click)。tag: type(impression|click) + backend(creative stats 落哪)。
     * 用于定向投放压测时的计费速率面板。
     */
    public void recordBilling(String backend, String type) {
        try {
            Counter.builder("ad_billing_total")
                    .description("Ad billing events (impression / click)")
                    .tag("component", "crowd-api")
                    .tag("backend", backend)
                    .tag("type", type)
                    .register(meterRegistry)
                    .increment();
        } catch (Exception e) {
            log.debug("Failed to record billing metric: {}", e.getMessage());
        }
    }
}
