package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.CampaignDTO;
import com.db.course.common.dto.CampaignReportVO;
import com.db.course.common.dto.PageResult;
import com.db.course.common.dto.ServedAdVO;
import com.db.course.common.entity.AdCampaign;
import com.db.course.common.entity.Advertiser;
import com.db.course.crowd.model.AdCreative;
import com.db.course.crowd.service.AdBillingService;
import com.db.course.crowd.service.AdCreativeReadService;
import com.db.course.crowd.service.AdvertiserService;
import com.db.course.crowd.service.CampaignService;
import com.db.course.crowd.service.TargetedAdService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * Controller for ad creative query operations.
 * <p>
 * Endpoints:
 * <ul>
 *   <li>GET /api/ad/creative/{adId} — Get a single ad creative by ID</li>
 *   <li>GET /api/ad/creatives — List ad creatives by advertiser</li>
 * </ul>
 */
@Slf4j
@RestController
@RequestMapping("/api/ad")
@RequiredArgsConstructor
public class AdController {

    private final AdCreativeReadService adCreativeReadService;
    private final AdvertiserService advertiserService;
    private final CampaignService campaignService;
    private final TargetedAdService targetedAdService;   // @Primary → TargetedAdRouter
    private final AdBillingService adBillingService;      // @Primary → AdBillingRouter

    /**
     * Get a single ad creative by its ad ID.
     *
     * @param adId the ad creative ID (e.g., "ad_hdl_hotpot_promo_001")
     * @return the ad creative with full nested content/targeting/stats
     */
    @GetMapping("/creative/{adId}")
    public ApiResponse<AdCreative> getCreative(@PathVariable String adId) {
        log.debug("Get ad creative: adId={}", adId);
        AdCreative creative = adCreativeReadService.getCreative(adId);

        if (creative == null) {
            return ApiResponse.fail("Ad creative not found: " + adId);
        }

        return ApiResponse.ok(creative);
    }

    /**
     * List ad creatives by advertiser with pagination.
     *
     * @param advertiserId the advertiser ID
     * @param page         page number (1-based, default 1)
     * @param size         page size (default 20, max 1000)
     * @return list of ad creatives for the advertiser
     */
    @GetMapping("/creatives")
    public ApiResponse<List<AdCreative>> listByAdvertiser(
            @RequestParam("advertiser_id") String advertiserId,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size) {

        log.debug("List ad creatives: advertiserId={}, page={}, size={}", advertiserId, page, size);
        List<AdCreative> creatives = adCreativeReadService.listByAdvertiser(advertiserId, page, size);
        return ApiResponse.ok(creatives);
    }

    /**
     * List all advertisers.
     */
    @GetMapping("/advertisers")
    public ApiResponse<List<Advertiser>> listAdvertisers() {
        log.debug("List all advertisers");
        return ApiResponse.ok(advertiserService.listAll());
    }

    /**
     * List campaigns with pagination and optional filters.
     */
    @GetMapping("/campaigns")
    public ApiResponse<PageResult<CampaignDTO>> listCampaigns(
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(required = false) Integer status,
            @RequestParam(name = "advertiser_id", required = false) String advertiserId) {
        log.debug("List campaigns: page={}, size={}, status={}, advertiserId={}", page, size, status, advertiserId);
        return ApiResponse.ok(campaignService.listCampaigns(page, size, status, advertiserId));
    }

    /**
     * Create a new campaign.
     */
    @PostMapping("/campaigns")
    public ApiResponse<AdCampaign> createCampaign(@RequestBody AdCampaign campaign) {
        log.debug("Create campaign: title={}", campaign.getTitle());
        AdCampaign created = campaignService.createCampaign(campaign);
        return ApiResponse.ok(created);
    }

    /**
     * Update campaign status (pause/resume).
     */
    @PutMapping("/campaigns/{id}/status")
    public ApiResponse<String> updateCampaignStatus(
            @PathVariable("id") String campaignId,
            @RequestBody Map<String, Integer> request) {
        Integer status = request.get("status");
        if (status == null) {
            return ApiResponse.fail("status is required");
        }
        log.debug("Update campaign status: campaignId={}, status={}", campaignId, status);
        boolean success = campaignService.updateCampaignStatus(campaignId, status);
        return success ? ApiResponse.ok("Updated") : ApiResponse.fail("Campaign not found: " + campaignId);
    }

    /**
     * Get campaign report data.
     */
    @GetMapping("/campaigns/{id}/report")
    public ApiResponse<CampaignReportVO> getCampaignReport(@PathVariable("id") String campaignId) {
        log.debug("Get campaign report: campaignId={}", campaignId);
        CampaignReportVO report = campaignService.getCampaignReport(campaignId);
        if (report == null) {
            return ApiResponse.fail("Campaign not found: " + campaignId);
        }
        return ApiResponse.ok(report);
    }

    // ==================== 定向投放 + 计费 ====================

    /**
     * 给指定用户挑一条定向广告(人群命中 + 图扩展 lookalike + 计费)。
     * 通过 X-Targeting-Backend 头选策略:polyglot(HBase+Neo4j+Mongo)/ mysql(全 MySQL)。
     * 这是 dining-api /homepage/ads?userId=X 真闭环调的端点,也是压测的核心负载。
     */
    @GetMapping("/serve/{userId}")
    public ApiResponse<ServedAdVO> serveTargetedAd(
            @PathVariable String userId,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String mealTime) {
        ServedAdVO served = targetedAdService.serveAd(userId, city, mealTime);
        return ApiResponse.ok(served);
    }

    /**
     * 记一次广告点击(计费:clicks +1、spend += bid_price、budget/balance 扣减)。
     * bid_price 从创意 targeting 读;计费后端随 X-Targeting-Backend 走。
     */
    @PostMapping("/click")
    public ApiResponse<Map<String, Object>> recordClick(@RequestBody Map<String, String> body) {
        String adId = body.get("ad_id");
        if (adId == null || adId.isBlank()) {
            return ApiResponse.fail("ad_id required");
        }
        // 取出价
        double bid = 0.0;
        AdCreative creative = adCreativeReadService.getCreative(adId);
        if (creative != null && creative.getTargeting() != null && creative.getTargeting().getBidPrice() != null) {
            bid = creative.getTargeting().getBidPrice();
        }
        adBillingService.recordClick(adId, bid);
        return ApiResponse.ok(Map.of("ad_id", adId, "billed_clicks", 1, "bid_price", bid));
    }
}
