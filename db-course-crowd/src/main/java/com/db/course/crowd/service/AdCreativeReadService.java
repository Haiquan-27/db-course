package com.db.course.crowd.service;

import com.db.course.crowd.model.AdCreative;

import java.util.List;

/**
 * Service interface for reading ad creative content.
 * <p>
 * Implementations are switched via @Profile:
 * <ul>
 *   <li>{@code @Profile("mongo")} — MongoDB find by ad_id, single document read</li>
 *   <li>{@code @Profile("mysql-json")} — MySQL JSON_EXTRACT from JSON columns (comparison)</li>
 * </ul>
 */
public interface AdCreativeReadService {

    /**
     * Get a single ad creative by its ad ID.
     *
     * @param adId the ad creative ID
     * @return the ad creative, or null if not found
     */
    AdCreative getCreative(String adId);

    /**
     * List ad creatives by advertiser with pagination.
     *
     * @param advertiserId the advertiser ID
     * @param page         page number (1-based)
     * @param size         page size
     * @return list of ad creatives for the advertiser
     */
    List<AdCreative> listByAdvertiser(String advertiserId, int page, int size);
}
