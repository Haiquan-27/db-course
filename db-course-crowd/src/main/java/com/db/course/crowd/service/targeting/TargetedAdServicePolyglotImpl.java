package com.db.course.crowd.service.targeting;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.AbstractTargetedAdService;
import com.db.course.crowd.service.AdBillingService;
import com.db.course.crowd.service.AdCreativeReadService;
import com.db.course.crowd.service.CrowdQueryService;
import com.db.course.crowd.service.GraphQueryService;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

/**
 * polyglot 策略({@code @StorageBackend("polyglot")}):成员判定 HBase、图扩展 Neo4j、
 * 创意读取 + 计费 MongoDB。每种工作负载用最擅长的 NoSQL。与 {@link TargetedAdServiceMysqlImpl}
 * 跑同一套逻辑、同样数据,压测时直观对比存储差异。
 */
@Service("targeted-ad-polyglot")
@StorageBackend("polyglot")
public class TargetedAdServicePolyglotImpl extends AbstractTargetedAdService {

    private final CrowdQueryService crowdService;
    private final GraphQueryService graphService;
    private final AdCreativeReadService adReadService;
    private final AdBillingService billingService;
    private final CrowdMetrics metrics;

    public TargetedAdServicePolyglotImpl(
            @Qualifier("crowd-hbase") CrowdQueryService crowdService,
            @Qualifier("graph-neo4j") GraphQueryService graphService,
            @Qualifier("ad-mongo") AdCreativeReadService adReadService,
            @Qualifier("billing-mongo") AdBillingService billingService,
            CrowdMetrics metrics) {
        this.crowdService = crowdService;
        this.graphService = graphService;
        this.adReadService = adReadService;
        this.billingService = billingService;
        this.metrics = metrics;
    }

    @Override protected CrowdQueryService crowdService() { return crowdService; }
    @Override protected GraphQueryService graphService() { return graphService; }
    @Override protected AdCreativeReadService adReadService() { return adReadService; }
    @Override protected AdBillingService billingService() { return billingService; }
    @Override protected CrowdMetrics metrics() { return metrics; }
    @Override public String strategy() { return "polyglot"; }
}
