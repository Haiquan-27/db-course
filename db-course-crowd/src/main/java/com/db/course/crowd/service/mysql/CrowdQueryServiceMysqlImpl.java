package com.db.course.crowd.service.mysql;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.CrowdUserVO;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.CrowdMeta;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.service.CrowdQueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;

/**
 * MySQL-backed implementation of {@link CrowdQueryService}.
 * <p>
 * Uses MyBatis mapper with standard SQL pagination (LIMIT/OFFSET).
 * This will be significantly slower than HBase for large datasets — that is the teaching point.
 * <p>
 * Activated by {@code @Profile("mysql")}.
 */
@Slf4j
@Service("crowd-mysql")
@RequiredArgsConstructor
@StorageBackend("mysql")
public class CrowdQueryServiceMysqlImpl implements CrowdQueryService {

    private final CrowdMetaMapper crowdMetaMapper;

    @Override
    public CrowdQueryResponse getCrowdById(String crowdId, int page, int size) {
        if (page < 1) {
            page = 1;
        }
        if (size < 1 || size > 10000) {
            size = 100;
        }

        int offset = (page - 1) * size;

        // In a real MySQL-backed crowd system, there would be a t_crowd_user
        // junction table storing (crowd_id, user_id, device_id, tags, add_time).
        // Here we query a representative paginated dataset.
        //
        // The LIMIT/OFFSET pagination performs a full table scan + filesort on
        // large tables -- exponentially slower than HBase range scan at scale.

        long startTime = System.nanoTime();
        List<CrowdUserVO> users = crowdMetaMapper.selectCrowdUsers(crowdId, offset, size);
        long totalCount = crowdMetaMapper.countCrowdUsers(crowdId);
        long elapsed = (System.nanoTime() - startTime) / 1_000_000L;

        log.info("[BENCHMARK] MySQL getCrowdById: crowdId={}, page={}, size={}, total={}, " +
                        "returned={}, latency_ms={}",
                crowdId, page, size, totalCount, users.size(), elapsed);

        return CrowdQueryResponse.builder()
                .crowdId(crowdId)
                .name(crowdId)
                .userCount(totalCount)
                .users(users)
                .backend("mysql")
                .build();
    }

    @Override
    public List<String> exportCrowdUsers(String crowdId) {
        long startTime = System.nanoTime();
        List<String> userIds = crowdMetaMapper.selectAllCrowdUserIds(crowdId);
        long elapsed = (System.nanoTime() - startTime) / 1_000_000L;

        log.info("[BENCHMARK] MySQL exportCrowdUsers: crowdId={}, total={}, latency_ms={}",
                crowdId, userIds.size(), elapsed);

        if (userIds == null) {
            return Collections.emptyList();
        }
        return userIds;
    }

    @Override
    public CrowdMeta getCrowdMeta(String crowdId) {
        CrowdMeta meta = crowdMetaMapper.selectByCrowdId(crowdId);
        if (meta == null) {
            meta = new CrowdMeta();
            meta.setCrowdId(crowdId);
            meta.setName(crowdId);
        }
        meta.setStorageType("mysql");
        return meta;
    }

    @Override
    public PageResult<CrowdMeta> listCrowds(int page, int size) {
        if (page < 1) {
            page = 1;
        }
        if (size < 1 || size > 10000) {
            size = 100;
        }
        int offset = (page - 1) * size;
        List<CrowdMeta> list = crowdMetaMapper.selectAllCrowdMeta(offset, size);
        long total = crowdMetaMapper.countAllCrowdMeta();
        return PageResult.of(total, list);
    }

    @Override
    public boolean isMember(String userId, String crowdId) {
        if (userId == null || crowdId == null) {
            return false;
        }
        // 走 t_crowd_user 的 (crowd_id, user_id) 索引(onboard 已建 idx_crowd_user)。
        // LIMIT 1 + 索引命中 = 单次点查,跟 HBase 的 Get 对标。
        return crowdMetaMapper.selectMembership(userId, crowdId) > 0;
    }
}
