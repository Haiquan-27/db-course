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

    /**
     * 按投放上下文(城市、餐段)找候选 active 广告创意 —— 定向投放的第一步。
     * 返回 status=active 且 targeting.cities 含 city、targeting.meal_times 含 mealTime
     * 的创意列表。city/mealTime 为 null 时该维度不过滤。
     * <p>
     * Mongo impl 用 {@code Filters.in("targeting.cities", city)} 嵌套字段查询;
     * MySQL impl 用 {@code JSON_OVERLAPS(JSON_EXTRACT(targeting,'$.cities'), ...)}。
     *
     * @param city     城市,可为 null(不过滤)
     * @param mealTime 餐段(breakfast/lunch/dinner/...),可为 null
     * @return 候选广告创意列表(按 bid_price 降序)
     */
    List<AdCreative> findActiveByContext(String city, String mealTime);
}
