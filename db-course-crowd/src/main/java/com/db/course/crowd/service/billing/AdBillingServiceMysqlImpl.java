package com.db.course.crowd.service.billing;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.crowd.mapper.CrowdMetaMapper;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.AdBillingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * MySQL 计费实现({@code @StorageBackend("mysql")})。创意 stats 写独立的 {@code t_ad_stats}
 * 高频计数表(INSERT ON DUPLICATE KEY UPDATE 自增)—— 刻意不写回 t_ad_creative.stats JSON 列,
 * 因为每次 impression 都 JSON_SET 整列代价太高;独立计数表是 MySQL 侧的高频写优化。
 * budget/balance 同样走 MySQL。全链路 MySQL,与 Mongo 实现对照。
 */
@Slf4j
@Service("billing-mysql")
@RequiredArgsConstructor
@StorageBackend("mysql")
public class AdBillingServiceMysqlImpl implements AdBillingService {

    private final CrowdMetaMapper crowdMetaMapper;
    private final CrowdMetrics crowdMetrics;

    @Override
    public void recordImpression(String adId) {
        if (adId == null) return;
        try {
            crowdMetaMapper.upsertAdImpression(adId);
            crowdMetrics.recordBilling("mysql", "impression");
        } catch (Exception e) {
            log.warn("MySQL recordImpression failed adId={}: {}", adId, e.getMessage());
        }
    }

    @Override
    public void recordClick(String adId, double bidPrice) {
        if (adId == null) return;
        try {
            crowdMetaMapper.incrementAdClick(adId, bidPrice);
            crowdMetaMapper.decrementBudgetByAd(adId, bidPrice);
            crowdMetaMapper.decrementBalanceByAd(adId, bidPrice);
            crowdMetrics.recordBilling("mysql", "click");
        } catch (Exception e) {
            log.warn("MySQL recordClick failed adId={}: {}", adId, e.getMessage());
        }
    }
}
