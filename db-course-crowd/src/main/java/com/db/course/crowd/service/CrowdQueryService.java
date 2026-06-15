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
}
