package com.db.course.crowd.service.mysql;

import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.model.AdCreative;
import com.db.course.crowd.service.AdCreativeReadService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.List;

/**
 * MySQL JSON-backed implementation of {@link AdCreativeReadService}.
 * <p>
 * Uses MySQL JSON_EXTRACT functions to read nested ad creative content from
 * MySQL JSON columns. This approach requires parsing and extracting individual
 * fields from the JSON document, which is functionally equivalent to MongoDB
 * but with different performance characteristics -- especially for deeply
 * nested structures.
 * <p>
 * Activated by {@code @Profile("mysql-json")}.
 */
@Slf4j
@Service("ad-mysql-json")
@RequiredArgsConstructor
@Profile("mysql-json")
public class AdCreativeReadServiceMysqlImpl implements AdCreativeReadService {

    private final CrowdMetaMapper crowdMetaMapper;

    @Override
    public AdCreative getCreative(String adId) {
        // In a real MySQL JSON implementation, the ad_creative data would be stored
        // in a table with a JSON column. The query would use JSON_EXTRACT:
        //
        // SELECT
        //   ad_id,
        //   advertiser_id,
        //   campaign_id,
        //   title,
        //   JSON_EXTRACT(content, '$.type') AS content_type,
        //   JSON_EXTRACT(content, '$.text') AS content_text,
        //   JSON_EXTRACT(content, '$.images') AS content_images,
        //   JSON_EXTRACT(content, '$.landing_url') AS landing_url,
        //   JSON_EXTRACT(targeting, '$.crowd_ids') AS target_crowd_ids,
        //   JSON_EXTRACT(targeting, '$.cities') AS target_cities,
        //   JSON_EXTRACT(stats, '$.impressions') AS impressions,
        //   JSON_EXTRACT(stats, '$.clicks') AS clicks,
        //   status
        // FROM t_ad_creative
        // WHERE ad_id = #{adId}
        //
        // JSON_EXTRACT returns JSON-encoded strings that need further parsing
        // in Java. MySQL 8.0+ also supports JSON_TABLE for more complex queries.
        //
        // Performance: MySQL JSON columns are stored in a binary format (similar
        // to BSON), so extraction is reasonably fast. However, updating individual
        // fields requires rewriting the entire JSON column, unlike MongoDB which
        // supports field-level updates.

        try {
            return crowdMetaMapper.selectAdCreativeByAdId(adId);
        } catch (Exception e) {
            log.warn("MySQL JSON getCreative failed (table may not exist): {}", e.getMessage());
            return null;
        }
    }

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
            List<AdCreative> result = crowdMetaMapper.selectAdCreativesByAdvertiser(advertiserId, offset, size);
            log.info("MySQL-JSON listByAdvertiser: advertiserId={}, page={}, size={}, found={}",
                    advertiserId, page, size, result != null ? result.size() : 0);
            return result != null ? result : Collections.emptyList();
        } catch (Exception e) {
            log.warn("MySQL JSON listByAdvertiser failed: {}", e.getMessage());
            return Collections.emptyList();
        }
    }
}
