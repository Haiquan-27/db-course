package com.db.course.crowd.service;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.CrowdMeta;
import com.db.course.crowd.monitor.CrowdMetrics;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Primary   // hbase/mysql/router 多个 CrowdQueryService bean 中，controller 注入优先 Router
public class CrowdQueryRouter extends BackendRouter<CrowdQueryService> implements CrowdQueryService {
    private final CrowdMetrics crowdMetrics;

    public CrowdQueryRouter(List<CrowdQueryService> impls, CrowdMetrics crowdMetrics) {
        super(impls, "hbase");
        this.crowdMetrics = crowdMetrics;
    }

    private CrowdQueryService pick() { return select(StorageContext.getCrowdBackend()); }

    @Override public CrowdQueryResponse getCrowdById(String crowdId, int page, int size) {
        long t0 = System.currentTimeMillis();
        CrowdQueryResponse resp;
        try { resp = pick().getCrowdById(crowdId, page, size); }
        finally { crowdMetrics.recordQuery(StorageContext.getCrowdBackend(), "get_crowd_by_id", System.currentTimeMillis() - t0); }
        if (resp != null) crowdMetrics.setActiveUsers(resp.getUserCount() == null ? 0 : resp.getUserCount());
        return resp;
    }
    @Override public List<String> exportCrowdUsers(String crowdId) {
        long t0 = System.currentTimeMillis();
        List<String> users = null;
        try { users = pick().exportCrowdUsers(crowdId); }
        finally { long ms = System.currentTimeMillis() - t0;
                  crowdMetrics.recordExport(StorageContext.getCrowdBackend(), "ids", ms, users != null ? users.size() : 0); }
        return users;
    }
    @Override public CrowdMeta getCrowdMeta(String crowdId) {
        long t0 = System.currentTimeMillis();
        try { return pick().getCrowdMeta(crowdId); }
        finally { crowdMetrics.recordQuery(StorageContext.getCrowdBackend(), "get_crowd_meta", System.currentTimeMillis() - t0); }
    }
    @Override public PageResult<CrowdMeta> listCrowds(int page, int size) {
        long t0 = System.currentTimeMillis();
        PageResult<CrowdMeta> r;
        try { r = pick().listCrowds(page, size); }
        finally { crowdMetrics.recordQuery(StorageContext.getCrowdBackend(), "list_crowds", System.currentTimeMillis() - t0); }
        if (r != null) crowdMetrics.setCrowdCount(r.getTotal());
        return r;
    }
    @Override public boolean isMember(String userId, String crowdId) {
        long t0 = System.currentTimeMillis();
        try { return pick().isMember(userId, crowdId); }
        finally { crowdMetrics.recordQuery(StorageContext.getCrowdBackend(), "is_member", System.currentTimeMillis() - t0); }
    }
}
