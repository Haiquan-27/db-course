package com.db.course.crowd.mapper;

import com.db.course.common.dto.CrowdUserVO;
import com.db.course.common.entity.CrowdMeta;
import com.db.course.crowd.model.AdCreative;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * MyBatis mapper for crowd packet metadata and related data access.
 * <p>
 * This mapper provides:
 * <ul>
 *   <li>CRUD operations on t_crowd_meta table</li>
 *   <li>Paginated crowd user queries (used by MySQL profile)</li>
 *   <li>Recursive CTE graph traversal (used by mysql-graph profile)</li>
 *   <li>JSON_EXTRACT ad creative queries (used by mysql-json profile)</li>
 * </ul>
 */
@Mapper
public interface CrowdMetaMapper {

    // ========== t_crowd_meta CRUD ==========

    /**
     * Select crowd metadata by crowd ID.
     */
    CrowdMeta selectByCrowdId(@Param("crowdId") String crowdId);

    /**
     * Select all crowd metadata with pagination.
     */
    List<CrowdMeta> selectAllCrowdMeta(@Param("offset") int offset, @Param("limit") int limit);

    /**
     * Count total crowd metadata rows.
     */
    long countAllCrowdMeta();

    /**
     * Insert crowd metadata.
     */
    int insertCrowdMeta(CrowdMeta crowdMeta);

    /**
     * Update crowd metadata.
     */
    int updateCrowdMeta(CrowdMeta crowdMeta);

    // ========== Crowd User Queries (MySQL profile) ==========

    /**
     * Paginated crowd user query with LIMIT/OFFSET.
     * Used by {@code @Profile("mysql")} implementation.
     */
    List<CrowdUserVO> selectCrowdUsers(@Param("crowdId") String crowdId,
                                       @Param("offset") int offset,
                                       @Param("limit") int limit);

    /**
     * Count total users in a crowd packet.
     */
    long countCrowdUsers(@Param("crowdId") String crowdId);

    /**
     * Export all user IDs for a crowd packet.
     */
    List<String> selectAllCrowdUserIds(@Param("crowdId") String crowdId);

    /**
     * 判定某 user 是否在某 crowd 中(定向投放成员判定)。走 (crowd_id,user_id) 索引。
     * 返回命中行数(>0 即成员)。
     */
    int selectMembership(@Param("userId") String userId, @Param("crowdId") String crowdId);

    // ========== Recursive CTE Graph Traversal (mysql-graph profile) ==========

    /**
     * Recursive CTE graph expansion from a seed crowd.
     * Uses WITH RECURSIVE to traverse t_user_graph_edge.
     */
    List<String> recursiveGraphExpand(@Param("seedCrowdId") String seedCrowdId,
                                      @Param("depth") int depth,
                                      @Param("expandType") String expandType,
                                      @Param("limit") int limit);

    /**
     * Recursive CTE similar users from a seed user.
     */
    List<String> recursiveSimilarUsers(@Param("userId") String userId,
                                       @Param("depth") int depth,
                                       @Param("limit") int limit);

    // ========== JSON_EXTRACT Ad Creative Queries (mysql-json profile) ==========

    /**
     * Select ad creative by ad ID using JSON_EXTRACT for nested fields.
     */
    AdCreative selectAdCreativeByAdId(@Param("adId") String adId);

    /**
     * Select ad creatives by advertiser with pagination.
     */
    List<AdCreative> selectAdCreativesByAdvertiser(@Param("advertiserId") String advertiserId,
                                                   @Param("offset") int offset,
                                                   @Param("limit") int limit);

    /**
     * 定向投放:按城市/餐段找 active 广告创意。targeting 是 JSON 列,用 JSON_OVERLAPS
     * 判定数组包含(city/mealTime 为 null 时该维度不过滤)。按 bid_price 降序,limit 50。
     */
    List<AdCreative> selectActiveAdsByContext(@Param("city") String city,
                                              @Param("mealTime") String mealTime);

    // ========== 广告计费(t_ad_stats 高频计数 + budget/balance 扣减) ==========

    /** t_ad_stats 的 impression 计数 +1(INSERT ON DUPLICATE KEY UPDATE 自增)。 */
    int upsertAdImpression(@Param("adId") String adId);

    /** t_ad_stats 的 click +1、spend += bidPrice。 */
    int incrementAdClick(@Param("adId") String adId, @Param("bidPrice") double bidPrice);

    /** 按 ad_id 扣减 campaign.budget(amount)。 */
    int decrementBudgetByAd(@Param("adId") String adId, @Param("amount") double amount);

    /** 按 ad_id(join campaign 拿 advertiser)扣减 advertiser.balance(amount)。 */
    int decrementBalanceByAd(@Param("adId") String adId, @Param("amount") double amount);

    // ========== Crowd List & Suggestions ==========

    List<CrowdMeta> selectCrowdMetaList(@Param("offset") int offset,
                                        @Param("limit") int limit);

    long countCrowdMetaTotal();

    List<CrowdMeta> selectCrowdSuggestions(@Param("keyword") String keyword,
                                           @Param("limit") int limit);

    List<CrowdMeta> selectTopCrowds(@Param("limit") int limit);
}
