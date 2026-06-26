package com.db.course.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Jedis;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Redis sink that updates real-time counters:
 * - INCR total event counter per day
 * - ZINCRBY per event-type counter per day, using hour as member
 * - PFADD HyperLogLog for online device estimation per hour
 * - Sets TTL expiry on each key (tracked with TTL-based eviction to avoid unbounded growth).
 */
public class RedisCounterSink extends RichSinkFunction<TrackEventCounter> {

    private static final long serialVersionUID = 1L;

    private static final String REDIS_HOST = "redis-svc.bigdata-infra-mxk.svc.cluster.local";
    private static final int REDIS_PORT = 6379;
    private static final int TOTAL_COUNTER_TTL = 604800;        // 7 days
    private static final int TYPE_COUNTER_TTL = 604800;         // 7 days
    private static final int ONLINE_HLL_TTL = 86400;            // 24 hours
    private static final int EXPIRY_TRACKER_MAX_SIZE = 500_000;
    private static final long EXPIRY_TRACKER_TTL_MS = 86_400_000L; // 24 hours

    /**
     * Per-student id injected from the job's {@code --student-id} parameter.
     * When non-empty, every Redis key this sink writes carries the id as a
     * segment so that students sharing one Redis instance cannot clobber each
     * other's counters (e.g. {@code track:counter:total:<studentId>:<dt>}).
     * Empty falls back to the legacy keys ({@code track:counter:total:<dt>})
     * for backward compatibility.
     */
    private final String studentId;

    /** Backward-compatible default constructor: legacy key layout, no student prefix. */
    public RedisCounterSink() {
        this("");
    }

    public RedisCounterSink(String studentId) {
        // Normalize null → "" so the prefix branch is skipped uniformly.
        this.studentId = studentId == null ? "" : studentId.trim();
    }

    private transient JedisPool jedisPool;
    private transient LinkedHashMap<String, Long> expiryTracker;

    @Override
    public void open(Configuration parameters) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(4);
        poolConfig.setMinIdle(1);
        jedisPool = new JedisPool(poolConfig, REDIS_HOST, REDIS_PORT);
        expiryTracker = new LinkedHashMap<String, Long>(1024, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Long> eldest) {
                return size() > EXPIRY_TRACKER_MAX_SIZE;
            }
        };
    }

    @Override
    public void invoke(TrackEventCounter counter, Context context) {
        if (counter == null || counter.getEventType() == null) {
            return;
        }

        String dt = counter.getDt() != null ? counter.getDt() : "unknown";
        String hour = counter.getHour() != null ? counter.getHour() : "00";

        // Per-student isolation. When studentId is empty we keep the legacy
        // key shape (track:counter:total:<dt>) so existing deployments keep
        // working without a --student-id argument.
        String totalKey;
        String typeKey;
        String onlineKey;
        if (studentId.isEmpty()) {
            totalKey = "track:counter:total:" + dt;
            typeKey = "track:counter:" + counter.getEventType() + ":" + dt;
            onlineKey = "track:online:" + dt + hour;
        } else {
            totalKey = "track:counter:total:" + studentId + ":" + dt;
            typeKey = "track:counter:" + studentId + ":" + counter.getEventType() + ":" + dt;
            onlineKey = "track:online:" + studentId + ":" + dt + hour;
        }

        try (Jedis jedis = jedisPool.getResource()) {
            // Total event counter (simple INCR)
            jedis.incr(totalKey);
            ensureExpiry(jedis, totalKey, TOTAL_COUNTER_TTL);

            // Per event-type hourly counter (Sorted Set)
            jedis.zincrby(typeKey, 1, hour);
            ensureExpiry(jedis, typeKey, TYPE_COUNTER_TTL);

            // Online device HLL
            if (counter.getDeviceId() != null) {
                jedis.pfadd(onlineKey, counter.getDeviceId());
                ensureExpiry(jedis, onlineKey, ONLINE_HLL_TTL);
            }
        }
    }

    private void ensureExpiry(Jedis jedis, String key, int ttl) {
        long now = System.currentTimeMillis();
        Long lastSet = expiryTracker.get(key);
        if (lastSet == null || (now - lastSet) > EXPIRY_TRACKER_TTL_MS) {
            expiryTracker.put(key, now);
            jedis.expire(key, ttl);
        }
    }

    @Override
    public void close() {
        if (jedisPool != null && !jedisPool.isClosed()) {
            jedisPool.close();
        }
    }
}
