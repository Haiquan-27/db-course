package com.db.course.crowd.service.mysql;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.exception.StorageBackendException;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.model.AdCreative;
import com.db.course.crowd.service.AdCreativeReadService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.List;

/**
 * MySQL JSON-backed implementation of {@link AdCreativeReadService}.
 * <p>
 * Reads the same ad-creative document shape that {@code AdCreativeReadServiceMongoImpl}
 * serves from MongoDB, but from the {@code t_ad_creative} table — whose
 * {@code content}, {@code targeting}, and {@code stats} columns are stored as
 * MySQL {@code JSON} values. The actual {@code JSON_EXTRACT / JSON_UNQUOTE / CAST}
 * SQL lives in {@link CrowdMetaMapper} (see {@code CrowdMetaMapper.xml},
 * {@code selectAdCreativeByAdId} / {@code selectAdCreativesByAdvertiser}); the
 * nested result is assembled into the {@code AdCreative.Content / Targeting / Stats}
 * POJOs via the {@code adCreativeResultMap} and the JSON-array TypeHandlers under
 * {@code com.db.course.crowd.mapper.handler}.
 *
 * <h3>Comparison notes (Mongo vs MySQL-JSON)</h3>
 * <ul>
 *   <li>MongoDB: the entire creative is one BSON document; one {@code find()}
 *       returns nested Content/Targeting/Stats with no parsing — fastest for
 *       document-shaped reads and field-level updates.</li>
 *   <li>MySQL JSON: columns are stored in a binary format comparable to BSON,
 *       but each nested scalar is extracted server-side with {@code JSON_EXTRACT}
 *       and {@code JSON_UNQUOTE}d, then CAST to typed columns; JSON arrays
 *       ({@code images}, {@code crowd_ids}, {@code cities}, {@code meal_times})
 *       are returned as JSON text and parsed client-side by the TypeHandlers.
 *       Functionally equivalent, different performance profile for deeply nested
 *       documents, and updating one nested field requires rewriting the whole
 *       JSON column.</li>
 * </ul>
 * <p>
 * Activated by {@code @Profile("mysql-json")}.
 */
@Slf4j
@Service("ad-mysql-json")
@RequiredArgsConstructor
@StorageBackend("mysql-json")
public class AdCreativeReadServiceMysqlImpl implements AdCreativeReadService {

    private final CrowdMetaMapper crowdMetaMapper;

    /**
     * Get a single ad creative by its ad ID.
     * <p>
     * Executes:
     * <pre>{@code
     * SELECT ad_id, advertiser_id, ...,
     *        JSON_UNQUOTE(JSON_EXTRACT(content, '$.type'))  AS content_type,
     *        JSON_EXTRACT(content, '$.images')              AS content_images,
     *        ...,
     *        JSON_UNQUOTE(JSON_EXTRACT(stats, '$.ctr'))     AS stats_ctr
     *   FROM t_ad_creative
     *  WHERE ad_id = #{adId}
     * }</pre>
     */
    @Override
    public AdCreative getCreative(String adId) {
        try {
            return crowdMetaMapper.selectAdCreativeByAdId(adId);
        } catch (Exception e) {
            log.error("MySQL-JSON getCreative failed for adId={}: {}", adId, e.getMessage(), e);
            throw new StorageBackendException(
                    "mysql-json", "MySQL JSON query failed: " + e.getMessage(), e);
        }
    }

    /**
     * List ad creatives by advertiser with pagination.
     * <p>
     * Executes the same JSON_EXTRACT projection as {@link #getCreative(String)}
     * filtered by {@code advertiser_id}, ordered by {@code create_time DESC}.
     */
    @Override
    public List<AdCreative> listByAdvertiser(String advertiserId, int page, int size) {
        if (page < 1) {
            page = 1;
        }
        if (size < 1 || size > 1000) {
            size = 20;
        }

        int offset = (page - 1) * size;

        try {
            List<AdCreative> result = crowdMetaMapper.selectAdCreativesByAdvertiser(
                    advertiserId, offset, size);
            log.info("MySQL-JSON listByAdvertiser: advertiserId={}, page={}, size={}, found={}",
                    advertiserId, page, size, result != null ? result.size() : 0);
            return result != null ? result : Collections.emptyList();
        } catch (Exception e) {
            log.error("MySQL-JSON listByAdvertiser failed for advertiserId={}: {}",
                    advertiserId, e.getMessage(), e);
            throw new StorageBackendException(
                    "mysql-json", "MySQL JSON query failed: " + e.getMessage(), e);
        }
    }

    @Override
    public List<AdCreative> findActiveByContext(String city, String mealTime) {
        // MySQL JSON 对照:用 JSON_OVERLAPS 判定数组包含,对标 Mongo 的 Filters.in。
        // 嵌套字段从 JSON 列里拆,每行都要 JSON_EXTRACT —— Mongo 的文档模型优势点。
        try {
            List<AdCreative> result = crowdMetaMapper.selectActiveAdsByContext(city, mealTime);
            log.info("MySQL-JSON findActiveByContext: city={}, mealTime={}, found={}",
                    city, mealTime, result != null ? result.size() : 0);
            return result != null ? result : Collections.emptyList();
        } catch (Exception e) {
            log.error("MySQL-JSON findActiveByContext failed: {}", e.getMessage(), e);
            throw new StorageBackendException(
                    "mysql-json", "MySQL JSON query failed: " + e.getMessage(), e);
        }
    }
}
