package com.db.course.crowd.service;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.CrowdMeta;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Primary   // hbase/mysql/router 多个 CrowdQueryService bean 中，controller 注入优先 Router
public class CrowdQueryRouter extends BackendRouter<CrowdQueryService> implements CrowdQueryService {
    public CrowdQueryRouter(List<CrowdQueryService> impls) { super(impls, "hbase"); }

    private CrowdQueryService pick() { return select(StorageContext.getCrowdBackend()); }

    @Override public CrowdQueryResponse getCrowdById(String crowdId, int page, int size) {
        return pick().getCrowdById(crowdId, page, size);
    }
    @Override public List<String> exportCrowdUsers(String crowdId) {
        return pick().exportCrowdUsers(crowdId);
    }
    @Override public CrowdMeta getCrowdMeta(String crowdId) {
        return pick().getCrowdMeta(crowdId);
    }
    @Override public PageResult<CrowdMeta> listCrowds(int page, int size) {
        return pick().listCrowds(page, size);
    }
}
