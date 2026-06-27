package com.db.course.dining.service.impl;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.dining.service.HomePageService;
import com.db.course.dining.vo.AdBannerVO;
import com.db.course.dining.vo.CuisineVO;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Primary   // cache/scan/router 三个 HomePageService bean 中，controller 注入优先选 Router
public class HomePageServiceRouter extends BackendRouter<HomePageService> implements HomePageService {
    public HomePageServiceRouter(List<HomePageService> impls) { super(impls, "cached"); }

    @Override
    public List<AdBannerVO> getActiveAds(int limit) {
        return select(StorageContext.getDiningCache()).getActiveAds(limit);
    }

    @Override
    public List<String> getHotKeywords(int limit) {
        return select(StorageContext.getDiningCache()).getHotKeywords(limit);
    }

    @Override
    public List<CuisineVO> getCuisines() {
        return select(StorageContext.getDiningCache()).getCuisines();
    }

    @Override
    public List<String> getDistricts() {
        return select(StorageContext.getDiningCache()).getDistricts();
    }
}
