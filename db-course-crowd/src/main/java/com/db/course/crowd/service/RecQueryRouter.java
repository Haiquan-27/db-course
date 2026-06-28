package com.db.course.crowd.service;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.RecommendationVO;
import com.db.course.crowd.monitor.CrowdMetrics;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Primary   // hbase/mysql/router 多个 RecQueryService bean 中，controller 注入优先 Router
public class RecQueryRouter extends BackendRouter<RecQueryService> implements RecQueryService {
    private final CrowdMetrics crowdMetrics;

    public RecQueryRouter(List<RecQueryService> impls, CrowdMetrics crowdMetrics) {
        super(impls, "hbase");
        this.crowdMetrics = crowdMetrics;
    }

    private RecQueryService pick() { return select(StorageContext.getCrowdBackend()); }

    @Override public List<RecommendationVO> getRecommendations(String userId, int limit, String city, String mealTime) {
        long t0 = System.currentTimeMillis();
        try { return pick().getRecommendations(userId, limit, city, mealTime); }
        finally { crowdMetrics.recordQuery(StorageContext.getCrowdBackend(), "get_recommendations", System.currentTimeMillis() - t0); }
    }
    @Override public String getBackendName() {
        return pick().getBackendName();
    }
}
