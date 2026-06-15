package com.db.course.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Jedis;

import java.util.HashSet;
import java.util.Set;

/**
 * Redis sink that updates real-time counters:
 * - INCR total event counter per day
 * - ZINCRBY per event-type counter per day, using hour as member
 * - PFADD HyperLogLog for online device estimation per hour
 * - Sets TTL expiry on each key (tracked to avoid redundant EXPIRE calls).
 */
public class RedisCounterSink extends RichSinkFunction<TrackEventCounter> {

    private static final long serialVersionUID = 1L;

    private static final String REDIS_HOST = "redis-svc";
    private static final int REDIS_PORT = 6379;
    private static final int TOTAL_COUNTER_TTL = 604800;        // 7 days
    private static final int TYPE_COUNTER_TTL = 604800;         // 7 days
    private static final int ONLINE_HLL_TTL = 86400;            // 24 hours

    private transient JedisPool jedisPool;
    private transient Set<String> expirySet;

    @Override
    public void open(Configuration parameters) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(4);
        poolConfig.setMinIdle(1);
        jedisPool = new JedisPool(poolConfig, REDIS_HOST, REDIS_PORT);
        expirySet = new HashSet<>();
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
        if (expirySet.add(key)) {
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
