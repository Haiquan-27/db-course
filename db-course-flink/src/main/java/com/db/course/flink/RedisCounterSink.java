package com.db.course.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Redis sink that updates real-time counters:
 * - INCR total event counter per day
 * - ZINCRBY per event-type counter per day, using hour as member
 * - PFADD HyperLogLog for online device estimation per hour
 * - Sets TTL expiry on each key (tracked with TTL-based eviction to avoid unbounded growth).
 *
 * 三个计数器走**一次 pipeline 往返**（见 {@link #invoke}）。这一点不是微优化：整条链
 * source → Filter → HBase id-mapping → 各 sink 共用**一个线程**（作业并行度为 1），
 * 所以每个事件在 Redis 上花掉的每个往返都是纯粹的阻塞时间，直接决定作业吞吐。
 * 实测（2026-12-01）：三条命令各自往返时端到端约 336 事件/秒，线程 dump 6/6 都停在
 * Jedis 的 socket read 上，而 Redis 自身只忙到 696 ops/s —— 瓶颈是往返次数，不是 Redis。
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

        try (Jedis jedis = jedisPool.getResource();
             Pipeline pipe = jedis.pipelined()) {
            // 三条命令排进同一个 pipeline，最后 sync() 一次收发 —— 往返由 3 次降到 1 次。
            // 语义不变：三条都是自增/去重型（INCR / ZINCRBY / PFADD），彼此无依赖，
            // 回执值本来就没有用到。Jedis 4.4 的 Pipeline.close() 只做 sync()，
            // 且 Pipeline(Jedis) 的 closeConnection=false，不会关掉池里的连接。

            // Total event counter (simple INCR)
            pipe.incr(totalKey);
            enqueueExpiry(pipe, totalKey, TOTAL_COUNTER_TTL);

            // Per event-type hourly counter (Sorted Set)
            pipe.zincrby(typeKey, 1, hour);
            enqueueExpiry(pipe, typeKey, TYPE_COUNTER_TTL);

            // Online device HLL
            if (counter.getDeviceId() != null) {
                pipe.pfadd(onlineKey, counter.getDeviceId());
                enqueueExpiry(pipe, onlineKey, ONLINE_HLL_TTL);
            }

            pipe.sync();
        }
    }

    /**
     * 只做"这个 key 要不要续期"的判断（读进程内的 {@code expiryTracker}，不发 I/O），
     * 需要时把 EXPIRE 排进**同一个** pipeline —— 所以续期不再额外占一次往返。
     */
    private void enqueueExpiry(Pipeline pipe, String key, int ttl) {
        long now = System.currentTimeMillis();
        Long lastSet = expiryTracker.get(key);
        if (lastSet == null || (now - lastSet) > EXPIRY_TRACKER_TTL_MS) {
            expiryTracker.put(key, now);
            pipe.expire(key, ttl);
        }
    }

    @Override
    public void close() {
        if (jedisPool != null && !jedisPool.isClosed()) {
            jedisPool.close();
        }
    }
}
