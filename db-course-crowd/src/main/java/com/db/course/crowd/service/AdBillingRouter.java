package com.db.course.crowd.service;

import com.db.course.common.config.StorageContext;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

/**
 * 计费路由(@Primary):按当前定向投放策略选计费后端 —— polyglot→Mongo 计费,
 * mysql→MySQL 计费。供独立计费端点(POST /api/ad/click)使用。
 * <p>
 * TargetedAdService 的两个 impl 用 {@code @Qualifier} 直接注入具体计费 bean,不走这里;
 * 本路由只服务"非编排路径"的单独计费调用。
 */
@Service
@Primary
public class AdBillingRouter implements AdBillingService {
    private final AdBillingService mongoBilling;
    private final AdBillingService mysqlBilling;

    public AdBillingRouter(@Qualifier("billing-mongo") AdBillingService mongoBilling,
                           @Qualifier("billing-mysql") AdBillingService mysqlBilling) {
        this.mongoBilling = mongoBilling;
        this.mysqlBilling = mysqlBilling;
    }

    private AdBillingService pick() {
        return "mysql".equals(StorageContext.getTargetingBackend()) ? mysqlBilling : mongoBilling;
    }

    @Override public void recordImpression(String adId) { pick().recordImpression(adId); }
    @Override public void recordClick(String adId, double bidPrice) { pick().recordClick(adId, bidPrice); }
}
