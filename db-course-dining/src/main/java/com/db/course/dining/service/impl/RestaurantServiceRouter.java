package com.db.course.dining.service.impl;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.PageResult;
import com.db.course.dining.service.RestaurantService;
import com.db.course.dining.vo.MenuVO;
import com.db.course.dining.vo.RestaurantDetailVO;
import com.db.course.dining.vo.RestaurantVO;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Primary   // cache/scan/router 三个 RestaurantService bean 中，controller 注入优先选 Router
public class RestaurantServiceRouter extends BackendRouter<RestaurantService> implements RestaurantService {
    public RestaurantServiceRouter(List<RestaurantService> impls) { super(impls, "cached"); }

    @Override
    public PageResult<RestaurantVO> listRestaurants(String cuisine, String city, String district,
                                                     String keyword, Integer priceMin, Integer priceMax,
                                                     String taste, String sort, int page, int size) {
        return select(StorageContext.getDiningCache())
                .listRestaurants(cuisine, city, district, keyword, priceMin, priceMax, taste, sort, page, size);
    }

    @Override
    public RestaurantDetailVO getDetail(String restaurantId) {
        return select(StorageContext.getDiningCache()).getDetail(restaurantId);
    }

    @Override
    public MenuVO getMenu(String restaurantId, String categoryId) {
        return select(StorageContext.getDiningCache()).getMenu(restaurantId, categoryId);
    }

    @Override
    public List<RestaurantVO> getRecommendations(String userId, String city, String mealTime, int limit) {
        return select(StorageContext.getDiningCache()).getRecommendations(userId, city, mealTime, limit);
    }

    @Override
    public List<String> getSuggestions(String keyword) {
        return select(StorageContext.getDiningCache()).getSuggestions(keyword);
    }
}
