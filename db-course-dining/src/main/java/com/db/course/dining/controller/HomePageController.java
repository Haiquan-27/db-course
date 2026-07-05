package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.ServedAdVO;
import com.db.course.dining.service.HomePageService;
import com.db.course.dining.vo.AdBannerVO;
import com.db.course.dining.vo.CuisineVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

import java.util.Collections;
import java.util.List;

/**
 * Homepage data aggregation controller.
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/homepage")
@RequiredArgsConstructor
public class HomePageController {

    private final HomePageService homePageService;
    private final RestTemplate restTemplate;

    @Value("${crowd.api.base-url:http://localhost:8081}")
    private String crowdApiBaseUrl;

    /**
     * 首页广告。带 userId 时走 crowd-api 定向投放(按用户人群挑广告 + 计费),
     * 不带 userId 时 fallback 到按预算排序的通用 Top-N。
     */
    @GetMapping("/ads")
    public ApiResponse<List<AdBannerVO>> getAds(
            @RequestParam(required = false, defaultValue = "5") int limit,
            @RequestParam(required = false) String userId,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String mealTime) {
        if (userId != null && !userId.isBlank()) {
            log.info("getAds targeted: userId={}, crowdApiBaseUrl={}", userId, crowdApiBaseUrl);
            try {
                StringBuilder url = new StringBuilder(crowdApiBaseUrl)
                        .append("/api/ad/serve/{userId}");
                if (city != null && !city.isBlank()) url.append("?city={city}");
                if (mealTime != null && !mealTime.isBlank()) {
                    url.append(city != null && !city.isBlank() ? "&" : "?").append("mealTime={mealTime}");
                }
                ApiResponse resp = restTemplate.getForObject(url.toString(), ApiResponse.class,
                        city != null && !city.isBlank() && mealTime != null && !mealTime.isBlank()
                                ? new Object[]{userId, city, mealTime}
                                : city != null && !city.isBlank() ? new Object[]{userId, city}
                                : mealTime != null && !mealTime.isBlank() ? new Object[]{userId, mealTime}
                                : new Object[]{userId});
                if (resp != null && resp.getCode() == 0 && resp.getData() != null) {
                    @SuppressWarnings("unchecked")
                    java.util.Map<String, Object> data = (java.util.Map<String, Object>) resp.getData();
                    String adId = (String) data.get("ad_id");
                    log.info("getAds serve response: code={}, adId={}, dataClass={}, keys={}",
                             resp.getCode(), adId, resp.getData().getClass().getSimpleName(), data.keySet());
                    if (adId != null) {
                        ServedAdVO served = ServedAdVO.builder()
                                .adId(adId)
                                .campaignId((String) data.get("campaign_id"))
                                .title((String) data.get("title"))
                                .advertiserId((String) data.get("advertiser_id"))
                                .brand((String) data.get("brand"))
                                .build();
                        return ApiResponse.ok(Collections.singletonList(toBanner(served)));
                    }
                }
            } catch (Exception e) {
                log.warn("Targeted ad serve failed for userId={}, fallback to Top-N: {}",
                        userId, e.getMessage());
            }
        }
        return ApiResponse.ok(homePageService.getActiveAds(limit));
    }

    /** 把定向投放返回的 ServedAdVO 转成食客侧的 AdBannerVO。 */
    private AdBannerVO toBanner(ServedAdVO served) {
        AdBannerVO vo = new AdBannerVO();
        vo.setAdId(served.getAdId());
        vo.setCampaignId(served.getCampaignId());
        vo.setTitle(served.getTitle());
        vo.setAdvertiserId(served.getAdvertiserId());
        vo.setBrand(served.getBrand());
        vo.setDescription(served.getBrand() != null
                ? served.getBrand() + " · " + served.getTitle() : served.getTitle());
        return vo;
    }

    @GetMapping("/hot-keywords")
    public ApiResponse<List<String>> getHotKeywords(
            @RequestParam(required = false, defaultValue = "10") int limit) {
        return ApiResponse.ok(homePageService.getHotKeywords(limit));
    }

    @GetMapping("/cuisines")
    public ApiResponse<List<CuisineVO>> getCuisines() {
        return ApiResponse.ok(homePageService.getCuisines());
    }

    @GetMapping("/districts")
    public ApiResponse<List<String>> getDistricts() {
        return ApiResponse.ok(homePageService.getDistricts());
    }
}
