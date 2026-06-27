package com.db.course.crowd.config;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.util.Map;

/**
 * Resolves the default storage backend for each dimension (crowd/graph/ad),
 * with per-student overrides that fall back to public defaults, then to
 * built-in defaults.
 * <p>
 * Key layout:
 * <ul>
 *   <li>per-student: {@code storage:default:{studentId}:{dim}}</li>
 *   <li>public:      {@code storage:default:{dim}}</li>
 * </ul>
 * Built-in fallbacks: {@code crowd=hbase, graph=neo4j, ad=mongo, dining=cached}.
 */
@Service
@RequiredArgsConstructor
public class DefaultBackendService {
    private final StringRedisTemplate redis;
    private static final Duration TTL = Duration.ofDays(30);
    private static final Map<String, String> DEFAULTS = Map.of(
            "crowd", "hbase", "graph", "neo4j", "ad", "mongo", "dining", "cached");

    public String getCrowd(String sid) {
        return get("crowd", sid);
    }

    public String getGraph(String sid) {
        return get("graph", sid);
    }

    public String getAd(String sid) {
        return get("ad", sid);
    }

    public String getCrowdPublic() {
        return getPublic("crowd");
    }

    String get(String dim, String sid) {
        if (sid != null && !sid.isBlank()) {
            String v = redis.opsForValue().get("storage:default:" + sid + ":" + dim);
            if (v != null) {
                return v;
            }
        }
        return getPublic(dim);
    }

    public String getPublic(String dim) {
        String v = redis.opsForValue().get("storage:default:" + dim);
        return v != null ? v : DEFAULTS.get(dim);
    }

    public void setStudent(String sid, String dim, String val) {
        redis.opsForValue().set("storage:default:" + sid + ":" + dim, val, TTL);
    }

    public void setPublic(String dim, String val) {
        redis.opsForValue().set("storage:default:" + dim, val, TTL);
    }
}
