package com.db.course.dining.service;

import com.db.course.dining.vo.AdBannerVO;
import com.db.course.dining.vo.CuisineVO;

import java.util.List;

/**
 * Service for homepage data aggregation (ads, hot keywords, cuisines, districts).
 */
public interface HomePageService {

    List<AdBannerVO> getActiveAds(int limit);

    List<String> getHotKeywords(int limit);

    List<CuisineVO> getCuisines();

    List<String> getDistricts();
}
