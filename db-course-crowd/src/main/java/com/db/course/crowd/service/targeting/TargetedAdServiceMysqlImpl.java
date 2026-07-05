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
 * mysql-only 策略({@code @StorageBackend("mysql")}):成员判定走 MySQL 索引、图扩展走
 * MySQL 递归 CTE、创意读取 + 计费全 MySQL。与 {@link TargetedAdServicePolyglotImpl} 跑
 * 同一套逻辑、同样数据 —— 是 polyglot 的关系库基线,压测时看 NoSQL 组合在图扩展等
 * 工作负载上的优势。
 */
@Service("targeted-ad-mysql")
@StorageBackend("mysql")
public class TargetedAdServiceMysqlImpl extends AbstractTargetedAdService {

    private final CrowdQueryService crowdService;
    private final GraphQueryService graphService;
    private final AdCreativeReadService adReadService;
    private final AdBillingService billingService;
    private final CrowdMetrics metrics;

    public TargetedAdServiceMysqlImpl(
            @Qualifier("crowd-mysql") CrowdQueryService crowdService,
            @Qualifier("graph-mysql") GraphQueryService graphService,
            @Qualifier("ad-mysql-json") AdCreativeReadService adReadService,
            @Qualifier("billing-mysql") AdBillingService billingService,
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
    @Override public String strategy() { return "mysql"; }
}
