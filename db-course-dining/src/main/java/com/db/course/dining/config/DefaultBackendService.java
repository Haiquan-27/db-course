package com.db.course.dining.config;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class DefaultBackendService {
    private final StringRedisTemplate redis;
    private static final Duration TTL = Duration.ofDays(30);
    private static final Map<String,String> DEFAULTS = Map.of(
            "dining", "cached", "crowd", "hbase", "graph", "neo4j", "ad", "mongo");

    public String getPublic(String dim) {
        try {
            String v = redis.opsForValue().get("storage:default:" + dim);
            return v != null ? v : DEFAULTS.getOrDefault(dim, "cached");
        } catch (Exception e) {
            // Redis unavailable (e.g. connection down, or a non-stubbed mock in tests):
            // fall back to the hardcoded default rather than NPE the caller. The
            // StorageContextInterceptor calls this on every request, so it must never throw.
            return DEFAULTS.getOrDefault(dim, "cached");
        }
    }
    public void setPublic(String dim, String val) {
        redis.opsForValue().set("storage:default:" + dim, val, TTL);
    }
}
