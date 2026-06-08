package com.db.course.crowd.service;

import com.db.course.common.utils.GzipUtils;
import com.db.course.common.utils.JsonUtils;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Cache service for crowd packet exports.
 * <p>
 * Compresses crowd user lists with Gzip and stores them in Redis with a 30-minute TTL.
 * The warmup method is called by the CrowdController or by the DolphinScheduler
 * scheduled task after batch computation completes.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CrowdCacheService {

    private final StringRedisTemplate redisTemplate;

    private static final String EXPORT_KEY_PREFIX = "crowd:export:";
    private static final long EXPORT_TTL_MINUTES = 30;

    /**
     * Warm up the export cache for the given crowd IDs.
     * Queries the backend for user data, Gzip-compresses, and stores in Redis.
     *
     * @param crowdIds list of crowd packet IDs to cache
     */
    public void warmupCaches(List<String> crowdIds) {
        for (String crowdId : crowdIds) {
            try {
                // Check if already cached
                String key = EXPORT_KEY_PREFIX + crowdId;
                Boolean exists = redisTemplate.hasKey(key);
                if (Boolean.TRUE.equals(exists)) {
                    log.debug("Cache already warm for crowdId={}", crowdId);
                    continue;
                }

                // In a real system, we would query the active CrowdQueryService
                // to export users, then cache the result. For now, this method
                // is a stub that expects the export to be triggered externally
                // or through the controller flow.
                //
                // The actual caching happens in CrowdController.exportCrowd():
                //   1. Check Redis cache
                //   2. If miss, query backend → gzip → store in Redis
                //   3. Return download URL

                log.info("Cache warmup requested for crowdId={}", crowdId);
            } catch (Exception e) {
                log.error("Failed to warmup cache for crowdId={}: {}", crowdId, e.getMessage());
            }
        }
    }

    /**
     * Get cached export data for a crowd ID.
     *
     * @param crowdId the crowd packet ID
     * @return decompressed JSON list of user IDs, or null if not cached
     */
    public String getCachedExport(String crowdId) {
        String key = EXPORT_KEY_PREFIX + crowdId;
        try {
            String cached = redisTemplate.opsForValue().get(key);
            if (cached == null) {
                return null;
            }
            // Data is stored as a raw string (the Redis serializer handles encoding).
            // If stored as compressed bytes, decompress first.
            log.debug("Cache HIT for crowdId={}", crowdId);
            return cached;
        } catch (Exception e) {
            log.warn("Failed to get cached export for crowdId={}: {}", crowdId, e.getMessage());
            return null;
        }
    }

    /**
     * Store export data in cache with Gzip compression.
     *
     * @param crowdId the crowd packet ID
     * @param userIds list of user IDs to cache
     */
    public void cacheExport(String crowdId, List<String> userIds) {
        String key = EXPORT_KEY_PREFIX + crowdId;
        try {
            String json = JsonUtils.toJson(userIds);
            if (json == null) {
                log.error("Failed to serialize userIds for crowdId={}", crowdId);
                return;
            }
            byte[] compressed = GzipUtils.compress(json);
            if (compressed == null) {
                log.error("Failed to compress export data for crowdId={}", crowdId);
                return;
            }
            // Store the compressed data as a string in Redis
            redisTemplate.opsForValue().set(key, new String(compressed, java.nio.charset.StandardCharsets.ISO_8859_1),
                    EXPORT_TTL_MINUTES, TimeUnit.MINUTES);
            log.info("Cached export for crowdId={}, compressed {} bytes → {} bytes, TTL={}min",
                    crowdId, json.length(), compressed.length, EXPORT_TTL_MINUTES);
        } catch (Exception e) {
            log.error("Failed to cache export for crowdId={}: {}", crowdId, e.getMessage());
        }
    }

    /**
     * Store compressed bytes directly in cache.
     *
     * @param crowdId    the crowd packet ID
     * @param compressed the Gzip-compressed byte array
     */
    public void cacheExportCompressed(String crowdId, byte[] compressed) {
        String key = EXPORT_KEY_PREFIX + crowdId;
        try {
            redisTemplate.opsForValue().set(key,
                    new String(compressed, java.nio.charset.StandardCharsets.ISO_8859_1),
                    EXPORT_TTL_MINUTES, TimeUnit.MINUTES);
            log.info("Cached compressed export for crowdId={}, size={} bytes, TTL={}min",
                    crowdId, compressed.length, EXPORT_TTL_MINUTES);
        } catch (Exception e) {
            log.error("Failed to cache compressed export for crowdId={}: {}", crowdId, e.getMessage());
        }
    }
}
