package com.db.course.crowd.service.billing;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.AdBillingService;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bson.conversions.Bson;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Mongo 计费实现({@code @StorageBackend("mongo")})。创意 stats(impressions/clicks/spend)
 * 用 Mongo {@code $inc} 在 BSON 文档里原子自增 —— 一次 updateOne 改完,无需 JSON_SET 整列。
 * campaign.budget / advertiser.balance 仍走 MySQL(关系表,只在 MySQL)。
 */
@Slf4j
@Service("billing-mongo")
@RequiredArgsConstructor
@StorageBackend("mongo")
public class AdBillingServiceMongoImpl implements AdBillingService {

    private final MongoDatabase mongoDatabase;
    private final CrowdMetaMapper crowdMetaMapper;
    private final CrowdMetrics crowdMetrics;

    @Value("${mongodb.collection-ad-creatives:ad_creatives}")
    private String collectionName;

    @Override
    public void recordImpression(String adId) {
        if (adId == null) return;
        try {
            MongoCollection<org.bson.Document> col = mongoDatabase.getCollection(collectionName);
            col.updateOne(Filters.eq("ad_id", adId), Updates.inc("stats.impressions", 1));
            crowdMetrics.recordBilling("mongo", "impression");
        } catch (Exception e) {
            log.warn("Mongo recordImpression failed adId={}: {}", adId, e.getMessage());
        }
    }

    @Override
    public void recordClick(String adId, double bidPrice) {
        if (adId == null) return;
        try {
            // 创意 stats:Mongo $inc(clicks +1, spend += bidPrice)
            MongoCollection<org.bson.Document> col = mongoDatabase.getCollection(collectionName);
            Bson inc = Updates.combine(Updates.inc("stats.clicks", 1), Updates.inc("stats.spend", bidPrice));
            col.updateOne(Filters.eq("ad_id", adId), inc);
            // budget/balance:MySQL(关系表)
            crowdMetaMapper.decrementBudgetByAd(adId, bidPrice);
            crowdMetaMapper.decrementBalanceByAd(adId, bidPrice);
            crowdMetrics.recordBilling("mongo", "click");
        } catch (Exception e) {
            log.warn("Mongo recordClick failed adId={}: {}", adId, e.getMessage());
        }
    }
}
