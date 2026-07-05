package com.db.course.crowd.service;

import com.db.course.common.dto.ServedAdVO;
import com.db.course.crowd.model.AdCreative;
import com.db.course.crowd.monitor.CrowdMetrics;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

/**
 * 定向投放编排骨架 —— 两种存储策略(polyglot / mysql)共用这套 5 步逻辑,
 * 只是注入的 4 个 service(CrowdQuery/Graph/AdRead/Billing)打到不同的库。
 * <p>
 * 每步都用 {@code crowd_query_duration_seconds{operation=serve_targeted_ad_<step>}} 埋点,
 * backend tag 是策略名,这样 Grafana 既能看整体 polyglot vs mysql,又能看分阶段瓶颈。
 */
@Slf4j
public abstract class AbstractTargetedAdService implements TargetedAdService {

    protected abstract CrowdQueryService crowdService();
    protected abstract GraphQueryService graphService();
    protected abstract AdCreativeReadService adReadService();
    protected abstract AdBillingService billingService();
    protected abstract CrowdMetrics metrics();

    @Override
    public ServedAdVO serveAd(String userId, String city, String mealTime) {
        String be = strategy();
        long t0;

        // ① 找候选广告(创意库:Mongo find / MySQL JSON_OVERLAPS)
        t0 = System.currentTimeMillis();
        List<AdCreative> candidates = adReadService().findActiveByContext(city, mealTime);
        metrics().recordQuery(be, "serve_targeted_ad_creative", System.currentTimeMillis() - t0);
        if (candidates == null || candidates.isEmpty()) {
            return fallback(be, null);
        }

        // ② 直接成员判定:userId 是否在候选广告的某 targeting crowd 里(成员库:HBase Get / MySQL 索引)
        t0 = System.currentTimeMillis();
        ServedAdVO direct = matchByMembership(userId, candidates, 10, false, be);
        metrics().recordQuery(be, "serve_targeted_ad_membership", System.currentTimeMillis() - t0);
        if (direct != null) {
            bill(direct);
            return direct;
        }

        // ③ 图扩展找相似用户(图库:Neo4j Cypher / MySQL 递归 CTE),再判一遍成员
        t0 = System.currentTimeMillis();
        List<String> similar = graphService().similarUsers(userId, 2, 20);
        ServedAdVO lookalike = matchSimilarByMembership(similar, candidates, 5, be);
        metrics().recordQuery(be, "serve_targeted_ad_graph", System.currentTimeMillis() - t0);
        if (lookalike != null) {
            bill(lookalike);
            return lookalike;
        }

        // 都没命中 → 兜底返回出价最高的候选(标记 fallback,不计 impression)
        return fallback(be, candidates.get(0));
    }

    private ServedAdVO matchByMembership(String userId, List<AdCreative> candidates,
                                         int maxAds, boolean lookalike, String be) {
        int checked = 0;
        for (AdCreative ad : candidates) {
            if (checked++ >= maxAds) break;
            List<String> crowdIds = crowdIdsOf(ad);
            if (crowdIds == null || crowdIds.isEmpty()) continue;
            for (String cid : crowdIds) {
                if (crowdService().isMember(userId, cid)) {
                    return buildVO(ad, cid, lookalike, be);
                }
            }
        }
        return null;
    }

    private ServedAdVO matchSimilarByMembership(List<String> similarUsers, List<AdCreative> candidates,
                                                int maxAds, String be) {
        if (similarUsers == null) return null;
        for (String simUser : similarUsers) {
            ServedAdVO m = matchByMembership(simUser, candidates, maxAds, true, be);
            if (m != null) return m;
        }
        return null;
    }

    private List<String> crowdIdsOf(AdCreative ad) {
        if (ad.getTargeting() == null) return null;
        return ad.getTargeting().getCrowdIds();
    }

    private ServedAdVO buildVO(AdCreative ad, String matchedCrowdId, boolean lookalike, String be) {
        Double bid = (ad.getTargeting() != null && ad.getTargeting().getBidPrice() != null)
                ? ad.getTargeting().getBidPrice() : 0.0;
        return ServedAdVO.builder()
                .adId(ad.getAdId())
                .campaignId(ad.getCampaignId())
                .title(ad.getTitle())
                .advertiserId(ad.getAdvertiserId())
                .bidPrice(bid)
                .matchedCrowdId(matchedCrowdId)
                .lookalike(lookalike)
                .backend(be)
                .fallback(false)
                .build();
    }

    private ServedAdVO fallback(String be, AdCreative ad) {
        if (ad == null) {
            return ServedAdVO.builder().backend(be).fallback(true).build();
        }
        Double bid = (ad.getTargeting() != null && ad.getTargeting().getBidPrice() != null)
                ? ad.getTargeting().getBidPrice() : 0.0;
        return ServedAdVO.builder()
                .adId(ad.getAdId())
                .campaignId(ad.getCampaignId())
                .title(ad.getTitle())
                .advertiserId(ad.getAdvertiserId())
                .bidPrice(bid)
                .matchedCrowdId(null)
                .lookalike(false)
                .backend(be)
                .fallback(true)
                .build();
    }

    private void bill(ServedAdVO ad) {
        long t0 = System.currentTimeMillis();
        if (ad.getAdId() != null) {
            billingService().recordImpression(ad.getAdId());
        }
        metrics().recordQuery(strategy(), "serve_targeted_ad_bill", System.currentTimeMillis() - t0);
    }
}
