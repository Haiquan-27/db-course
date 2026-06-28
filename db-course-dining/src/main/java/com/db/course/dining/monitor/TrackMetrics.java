package com.db.course.dining.monitor;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom Micrometer metrics for the Dining platform (System A).
 * Exposes business metrics to Prometheus via /actuator/prometheus.
 *
 * Key metrics:
 * - track_event_total: Counter for tracking events (tags: event_type, page)
 * - track_event_process_duration: Timer for event processing
 * - order_created_total: Counter for orders created
 * - active_sessions: Gauge for active user sessions
 * - api_request_duration_seconds: Timer for API endpoints (tags: method, uri, status)
 */
@Component
public class TrackMetrics {

    private final MeterRegistry meterRegistry;

    // --- Gauges ---
    private final AtomicLong activeSessionsGauge;
    private final AtomicLong totalOrdersGauge;

    public TrackMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Counter: total tracking events by event type
        Counter.builder("track_event_total")
                .description("Total number of tracking events received")
                .tag("component", "dining-api")
                .register(meterRegistry);

        // Counter: total orders
        Counter.builder("order_created_total")
                .description("Total number of orders created")
                .tag("component", "dining-api")
                .register(meterRegistry);

        // Gauges
        this.activeSessionsGauge = new AtomicLong(0);
        meterRegistry.gauge("dining_active_sessions", activeSessionsGauge);

        this.totalOrdersGauge = new AtomicLong(0);
        meterRegistry.gauge("dining_total_orders", totalOrdersGauge);
    }

    // ========== Track Event Metrics ==========

    /**
     * Increment the track event counter for a specific event type.
     */
    public void incrementTrackEvent(String eventType) {
        Counter.builder("track_event_total")
                .description("Total number of tracking events received")
                .tag("event_type", eventType != null ? eventType : "unknown")
                .register(meterRegistry)
                .increment();
    }

    /**
     * Increment the track event counter with event type and page.
     */
    public void incrementTrackEvent(String eventType, String pageUrl) {
        Counter.builder("track_event_total")
                .description("Total number of tracking events received")
                .tag("event_type", eventType != null ? eventType : "unknown")
                .tag("page", pageUrl != null ? pageUrl : "unknown")
                .register(meterRegistry)
                .increment();
    }

    /**
     * Record the processing duration of a track event.
     */
    public void recordTrackEventProcessing(long millis) {
        Timer.builder("track_event_process_duration_seconds")
                .description("Processing duration for track events")
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry)
                .record(millis, TimeUnit.MILLISECONDS);
    }

    /**
     * Record the processing duration with event type tag.
     */
    public void recordTrackEventProcessing(String eventType, long millis) {
        Timer.builder("track_event_process_duration_seconds")
                .description("Processing duration for track events")
                .tag("event_type", eventType != null ? eventType : "unknown")
                .publishPercentileHistogram(true)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry)
                .record(millis, TimeUnit.MILLISECONDS);
    }

    // ========== Order Metrics ==========

    /**
     * Increment the order created counter.
     */
    public void incrementOrder(String restaurantId) {
        Counter.builder("order_created_total")
                .description("Total number of orders created")
                .tag("restaurant_id", restaurantId != null ? restaurantId : "unknown")
                .register(meterRegistry)
                .increment();
    }

    /**
     * Record order amount distribution.
     */
    public void recordOrderAmount(double amount) {
        DistributionSummary.builder("order_amount")
                .tag("component", "dining-api")
                .register(meterRegistry)
                .record(amount);
    }

    // ========== Batch Event Metrics ==========

    /**
     * Record a batch of track events.
     */
    public void incrementBatchEvents(int batchSize) {
        Counter.builder("track_event_batch_total")
                .description("Total number of batch tracking requests")
                .register(meterRegistry)
                .increment();

        Counter.builder("track_event_batch_items_total")
                .description("Total items in batch requests")
                .register(meterRegistry)
                .increment(batchSize);
    }

    // ========== Device ID Metrics ==========

    /**
     * Increment the device ID generation counter.
     */
    public void incrementDeviceIdGenerated() {
        Counter.builder("device_id_generated_total")
                .description("Total number of device IDs generated")
                .register(meterRegistry)
                .increment();
    }

    // ========== Gauge Updates ==========

    /**
     * Update the active sessions gauge.
     */
    public void setActiveSessions(long count) {
        activeSessionsGauge.set(count);
    }

    /**
     * Update the total orders gauge for today.
     */
    public void setTotalOrdersToday(long count) {
        totalOrdersGauge.set(count);
    }

    // ========== Redis Counter Metrics ==========

    /**
     * Record Redis counter update latency.
     */
    public void recordRedisCounterUpdate(long millis) {
        Timer.builder("redis_counter_update_duration_seconds")
                .description("Duration of Redis counter update operations")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry)
                .record(millis, TimeUnit.MILLISECONDS);
    }

    /**
     * Record Redis HLL (HyperLogLog) update.
     */
    public void incrementRedisHllUpdate() {
        Counter.builder("redis_hll_update_total")
                .description("Total Redis HyperLogLog PFADD operations")
                .register(meterRegistry)
                .increment();
    }
}
