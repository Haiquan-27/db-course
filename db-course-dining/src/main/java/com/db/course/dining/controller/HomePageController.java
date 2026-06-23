package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.dining.service.HomePageService;
import com.db.course.dining.vo.AdBannerVO;
import com.db.course.dining.vo.CuisineVO;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Homepage data aggregation controller.
 */
@RestController
@RequestMapping("/api/v1/homepage")
@RequiredArgsConstructor
public class HomePageController {

    private final HomePageService homePageService;

    @GetMapping("/ads")
    public ApiResponse<List<AdBannerVO>> getAds(
            @RequestParam(required = false, defaultValue = "5") int limit) {
        return ApiResponse.ok(homePageService.getActiveAds(limit));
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
