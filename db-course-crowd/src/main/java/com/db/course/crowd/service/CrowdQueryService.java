package com.db.course.crowd.service;

import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.CrowdUserVO;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.CrowdMeta;

import java.util.List;

/**
 * Service interface for crowd packet queries.
 * <p>
 * Implementations are switched via @Profile:
 * <ul>
 *   <li>{@code @Profile("hbase")} — HBase scan by reversed crowd_id row key prefix</li>
 *   <li>{@code @Profile("mysql")} — MySQL paginated query via MyBatis</li>
 * </ul>
 */
public interface CrowdQueryService {

    /**
     * Paginated query of users in a crowd packet.
     *
     * @param crowdId the crowd packet ID
     * @param page    page number (1-based)
     * @param size    page size
     * @return paginated crowd user list with metadata
     */
    CrowdQueryResponse getCrowdById(String crowdId, int page, int size);

    /**
     * Full export of all user IDs in a crowd packet.
     *
     * @param crowdId the crowd packet ID
     * @return list of all user IDs
     */
    List<String> exportCrowdUsers(String crowdId);

    /**
     * Retrieve metadata for a crowd packet.
     *
     * @param crowdId the crowd packet ID
     * @return crowd metadata entity
     */
    CrowdMeta getCrowdMeta(String crowdId);

    /**
     * Paginated list of all crowd packet metadata.
     *
     * @param page page number (1-based)
     * @param size page size
     * @return paginated list of crowd metadata
     */
    PageResult<CrowdMeta> listCrowds(int page, int size);

    /**
     * 判断某用户是否是某人群包的成员(定向投放的核心查询)。
     * <p>
     * HBase impl:行键点查 {@code Get(reverse(crowdId)+" "+userId)} —— 正向点查,
     * 不需要反向表,微秒级。MySQL impl:走 {@code (crowd_id,user_id)} 索引。
     * 这是定向广告投放"用户→是否命中广告定向人群"判定的原子操作,刻意用正向点查
     * 避开"用户→人群"反向查(HBase 反向查要全表扫)。
     *
     * @param userId  用户 id
     * @param crowdId 人群包 id
     * @return true 表示该用户在该人群包中
     */
    boolean isMember(String userId, String crowdId);
}
