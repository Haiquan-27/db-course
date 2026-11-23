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

    // 应用与 Redis 同 namespace，短服务名即可（原为写死的 redis-svc.bigdata-infra-mxk...，
    // 换 namespace 后就连不上了）。可用 --redis-host 覆盖。
    private static final String DEFAULT_REDIS_HOST = "redis-svc";
    private static final int REDIS_PORT = 6379;
    private static final int TOTAL_COUNTER_TTL = 604800;        // 7 days
    private static final int TYPE_COUNTER_TTL = 604800;         // 7 days
    private static final int ONLINE_HLL_TTL = 86400;            // 24 hours
    private static final int EXPIRY_TRACKER_MAX_SIZE = 500_000;
    private static final long EXPIRY_TRACKER_TTL_MS = 86_400_000L; // 24 hours

    private final String redisHost;

    public RedisCounterSink() {
        this(DEFAULT_REDIS_HOST);
    }

    public RedisCounterSink(String redisHost) {
        this.redisHost = (redisHost == null || redisHost.isEmpty()) ? DEFAULT_REDIS_HOST : redisHost;
    }

    private transient JedisPool jedisPool;
    private transient LinkedHashMap<String, Long> expiryTracker;

    @Override
    public void open(Configuration parameters) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(4);
        poolConfig.setMinIdle(1);
        jedisPool = new JedisPool(poolConfig, redisHost, REDIS_PORT);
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

        String totalKey = "track:counter:total:" + dt;
        String typeKey = "track:counter:" + counter.getEventType() + ":" + dt;
        String onlineKey = "track:online:" + dt + hour;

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
