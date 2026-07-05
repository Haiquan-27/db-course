package com.db.course.crowd.service;

/**
 * 广告计费服务(定向投放展示/点击后的实时回写)。
 * <p>
 * 两种实现对照:
 * <ul>
 *   <li>{@code AdBillingServiceMongoImpl}({@code @StorageBackend("mongo")}):创意 stats
 *       用 Mongo {@code $inc} 原子自增(impressions/clicks/spend 都在 BSON 文档里,一次 update)。</li>
 *   <li>{@code AdBillingServiceMysqlImpl}({@code @StorageBackend("mysql")}):stats 写独立的
 *       {@code t_ad_stats} 高频计数表(避免每次 impression 都 JSON_SET 整列)。</li>
 * </ul>
 * 两种实现的 campaign.budget / advertiser.balance 都走 MySQL(这两张是关系表,只在 MySQL),
 * 由 {@link com.db.course.crowd.mapper.CrowdMetaMapper} 的 decrement 方法统一处理。
 * <p>
 * 计费埋点:{@link com.db.course.crowd.monitor.CrowdMetrics#recordBilling} 记
 * {@code ad_billing_total{type=impression|click, backend}} Counter。
 */
public interface AdBillingService {

    /**
     * 记一次展示(impression):创意 stats.impressions +1。
     *
     * @param adId 广告创意 id
     */
    void recordImpression(String adId);

    /**
     * 记一次点击(click):创意 stats.clicks +1、stats.spend += bidPrice;
     * 并扣减 campaign.budget 和 advertiser.balance 各 bidPrice。
     *
     * @param adId     广告创意 id
     * @param bidPrice 单次点击出价(CPC)
     */
    void recordClick(String adId, double bidPrice);
}
