package com.db.course.analytics.monitor;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom Micrometer metrics for the user-behaviour analytics platform.
 * Exposed to Prometheus via /actuator/prometheus.
 *
 * The two timers below are the point of the whole exercise: they are what makes the
 * "pre-aggregated query is milliseconds, per-user query is seconds" claim measurable
 * instead of anecdotal. {@code source} is either {@code mysql} (ADS pre-aggregated,
 * Redis-cached) or {@code spark} (Spark Thrift Server, computed on the fly).
 *
 * Key metrics:
 * - analytics_query_duration_seconds: Timer for every analytics query (tags: source, operation)
 * - analytics_query_total: Counter per (source, operation, outcome)
 * - analytics_cache_hit_ratio: Derived gauge for the Redis cache in front of the ADS tables
 * - analytics_online_devices: Gauge for real-time online devices (latest minute, exact dedup from MySQL)
 */
@Slf4j
@Component
public class AnalyticsMetrics {

    private final MeterRegistry meterRegistry;

    private final AtomicLong onlineDevicesGauge;
    private final AtomicLong cacheHitsGauge;
    private final AtomicLong cacheMissesGauge;

    public AnalyticsMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Pre-register with placeholder tags so the series exist (and Grafana stops
        // showing "no data") before the first real query arrives.
        registerQueryTimer("none", "none");

        this.onlineDevicesGauge = new AtomicLong(0);
        meterRegistry.gauge("analytics_online_devices", onlineDevicesGauge);

        this.cacheHitsGauge = new AtomicLong(0);
        this.cacheMissesGauge = new AtomicLong(0);
        meterRegistry.gauge("analytics_cache_hits", cacheHitsGauge);
        meterRegistry.gauge("analytics_cache_misses", cacheMissesGauge);
        meterRegistry.gauge("analytics_cache_hit_ratio", this, AnalyticsMetrics::getCacheHitRatio);
    }

    /** @param source {@code mysql} (ADS, Redis-cached) or {@code spark} (Spark Thrift Server). */
    private Timer registerQueryTimer(String source, String operation) {
        return Timer.builder("analytics_query_duration_seconds")
                .description("Duration of analytics API queries, split by where the answer came from")
                .tag("component", "analytics-api")
                .tag("source", source)
                .tag("operation", operation)
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);
    }

    /** Start a query timer sample. Call {@link #stopQueryTimer} when done. */
    public Timer.Sample startQueryTimer() {
        return Timer.start(meterRegistry);
    }

    /**
     * Stop a query timer sample and record it under (source, operation).
     *
     * @return duration in nanoseconds
     */
    public long stopQueryTimer(Timer.Sample sample, String source, String operation) {
        long nanos = sample.stop(registerQueryTimer(source, operation));
        Counter.builder("analytics_query_total")
                .description("Analytics API queries")
                .tag("component", "analytics-api")
                .tag("source", source)
                .tag("operation", operation)
                .register(meterRegistry)
                .increment();
        return nanos;
    }

    // ---------- Redis cache in front of the ADS tables ----------

    public void recordCacheHit() {
        cacheHitsGauge.incrementAndGet();
    }

    public void recordCacheMiss() {
        cacheMissesGauge.incrementAndGet();
    }

    private double getCacheHitRatio() {
        long hits = cacheHitsGauge.get();
        long total = hits + cacheMissesGauge.get();
        return total > 0 ? (double) hits / total : 0.0;
    }

    // ---------- Real-time gauge (written by the Flink leg) ----------

    /** Update the online-device gauge from the latest minute point (Flink 分钟窗口精确去重). */
    public void setOnlineDevices(long count) {
        onlineDevicesGauge.set(count);
    }

    /** Best-effort counter used by the health/aggregation paths; never fails a request. */
    public void recordError(String operation) {
        try {
            Counter.builder("analytics_query_errors_total")
                    .description("Analytics API query failures")
                    .tag("component", "analytics-api")
                    .tag("operation", operation)
                    .register(meterRegistry)
                    .increment();
        } catch (Exception e) {
            log.debug("Failed to record error metric: {}", e.getMessage());
        }
    }

    /** Exposed for tests that need to assert on a timer's recorded count. */
    public Timer timer(String source, String operation) {
        return registerQueryTimer(source, operation);
    }

    static long millisOf(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }
}
