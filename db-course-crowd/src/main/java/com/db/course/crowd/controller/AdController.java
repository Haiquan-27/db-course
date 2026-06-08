package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.crowd.model.AdCreative;
import com.db.course.crowd.service.AdCreativeReadService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import java.util.List;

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
}
