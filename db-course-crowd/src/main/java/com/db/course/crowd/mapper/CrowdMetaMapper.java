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
}
