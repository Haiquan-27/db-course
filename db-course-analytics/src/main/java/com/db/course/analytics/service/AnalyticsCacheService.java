package com.db.course.analytics.service;

import com.db.course.analytics.monitor.AnalyticsMetrics;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.function.Supplier;

/**
 * ADS 查询结果前面的那一层 Redis 缓存。
 *
 * <p>为什么还要缓存：MySQL 那边已经是"提前聚合好的小表"，单查本来就快（个位数毫秒）。
 * 缓存买的不是单次延迟，而是<b>首页那种一次打十几个接口</b>的场景 —— 十几次往返里
 * 省掉十几次 JDBC 连接、解析、序列化。TTL 因此不要设长：数据是 T+1 的，缓存比
 * 批处理还新是没有意义的，而设长了只会让补数之后的页面继续显示旧数字。
 *
 * <p>三条必须守住的约定：
 * <ol>
 *   <li><b>Redis 挂了不能让请求失败。</b> 缓存是加速器不是数据源，连不上就当没有它，
 *       照样回 MySQL 的结果。任何一条 get/set 抛异常都在这里被吃掉并记 debug 日志 ——
 *       把 Redis 的可用性绑到 API 的可用性上，是最没必要的耦合。</li>
 *   <li><b>key 必须能表达全部查询参数。</b> key 里漏一个参数（比如分布分析的
 *       {@code dimension}）会让两个不同维度互相覆盖，页面表现是"切了维度但图没变"，
 *       而且只有缓存命中时才复现 —— 最难查的一类 bug。所以 key 由调用方显式拼全，
 *       这里不做任何"智能"推断。</li>
 *   <li><b>不缓存 null。</b> {@code writeValueAsString(null)} 是字符串 {@code "null"}，
 *       读回来也是 null，和"没命中"无法区分；一旦某次 loader 返回 null，这个 key 会
 *       在 TTL 内一直返回 null，看上去就像数据永远查不出来。</li>
 * </ol>
 */
@Slf4j
@Service
public class AnalyticsCacheService {

    private final ObjectProvider<StringRedisTemplate> redisProvider;
    private final AnalyticsMetrics metrics;
    private final ObjectMapper objectMapper;

    /** 与页面上"数据更新到 T+1"这句话对齐：补数之后最多 5 分钟页面就跟着变。 */
    private final Duration ttl;

    /** key 的长度上限。超过就换成固定长度的哈希，避免一个长参数拼出几百字节的 key。 */
    private static final int MAX_KEY_LENGTH = 160;

    public AnalyticsCacheService(ObjectProvider<StringRedisTemplate> redisProvider,
                                 AnalyticsMetrics metrics,
                                 @Value("${analytics.cache.ttl-seconds:300}") long ttlSeconds) {
        this.redisProvider = redisProvider;
        this.metrics = metrics;
        this.ttl = Duration.ofSeconds(ttlSeconds);
        // 自己一份 ObjectMapper，不用容器里那个：这里存的是纯数据（DTO 列表、Spark 结果行），
        // 不需要 default typing 那种把类名写进 JSON 的行为 —— 那样缓存里会散落
        // ["java.util.ArrayList", [...]] 之类的形状，改包名就全部失效。
        this.objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(SerializationFeature.WRITE_DATES_WITH_ZONE_ID);
    }

    /**
     * 取缓存，没有就 {@code loader.get()} 算一次并写回。
     *
     * @param key  完整、唯一的缓存 key（见类注释第 2 条），调用方用 {@link #key} 拼
     * @param type 结果类型；必须用 {@link TypeReference} 而不是 {@code Class}，
     *             否则 {@code List<EventDaily>} 会被反序列化成 {@code List<LinkedHashMap>}
     */
    public <T> T getOrLoad(String key, TypeReference<T> type, Supplier<T> loader) {
        StringRedisTemplate redis = redisProvider.getIfAvailable();
        if (redis != null) {
            try {
                String cached = redis.opsForValue().get(key);
                if (cached != null) {
                    metrics.recordCacheHit();
                    return objectMapper.readValue(cached, type);
                }
            } catch (Exception e) {
                // 反序列化失败也走这里：老版本写进去的形状和新 DTO 不兼容时，
                // 正确反应是当作没命中重算，而不是把 500 抛给用户。
                log.debug("缓存读取失败，按未命中处理 key={}: {}", key, e.getMessage());
            }
        }

        metrics.recordCacheMiss();
        T value = loader.get();
        if (value != null && redis != null) {
            try {
                redis.opsForValue().set(key, objectMapper.writeValueAsString(value), ttl);
            } catch (Exception e) {
                log.debug("缓存写入失败，忽略 key={}: {}", key, e.getMessage());
            }
        }
        return value;
    }

    /**
     * 拼 key：{@code analytics:<operation>:<part>:<part>…}。
     *
     * <p>null 参数会变成空串而不是被跳过 —— 跳过会让
     * {@code (from=a, to=null)} 和 {@code (from=null, to=a)} 撞成同一个 key。
     */
    public String key(String operation, Object... parts) {
        StringBuilder sb = new StringBuilder("analytics:").append(operation);
        for (Object p : parts) {
            sb.append(':').append(p == null ? "" : p);
        }
        if (sb.length() <= MAX_KEY_LENGTH) {
            return sb.toString();
        }
        return "analytics:" + operation + ":h:" + sha256(sb.toString());
    }

    private static String sha256(String s) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(s.getBytes(StandardCharsets.UTF_8)), 0, 12);
        } catch (Exception e) {
            // 理论上到不了（JDK 自带 SHA-256）。真到了就退化成 hashCode，
            // 只影响缓存命中率，不影响正确性 —— 不值得让整个请求失败。
            return Integer.toHexString(s.hashCode());
        }
    }

    /** 供健康检查/调试：缓存后面到底连上没有。 */
    public Map<String, Object> status() {
        StringRedisTemplate redis = redisProvider.getIfAvailable();
        if (redis == null) {
            return Map.of("available", false, "reason", "no StringRedisTemplate bean");
        }
        try {
            redis.getConnectionFactory().getConnection().ping();
            return Map.of("available", true, "ttlSeconds", ttl.toSeconds());
        } catch (Exception e) {
            return Map.of("available", false, "reason", String.valueOf(e.getMessage()));
        }
    }
}
