package com.db.course.crowd.service;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.ExpandRequest;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Primary   // neo4j/mysql-graph/router 多个 GraphQueryService bean 中，controller 注入优先 Router
public class GraphQueryRouter extends BackendRouter<GraphQueryService> implements GraphQueryService {
    public GraphQueryRouter(List<GraphQueryService> impls) { super(impls, "neo4j"); }

    private GraphQueryService pick() { return select(StorageContext.getGraphBackend()); }

    @Override public CrowdQueryResponse expandCrowd(ExpandRequest request) {
        return pick().expandCrowd(request);
    }
    @Override public List<String> similarUsers(String userId, int depth, int limit) {
        return pick().similarUsers(userId, depth, limit);
    }
}
