package com.db.course.dining.service;

import com.db.course.dining.vo.MenuVO;
import com.db.course.dining.vo.RestaurantDetailVO;
import com.db.course.dining.vo.RestaurantVO;

import java.util.List;

/**
 * Service interface for restaurant operations.
 */
public interface RestaurantService {

    /**
     * List restaurants with pagination and filters.
     */
    com.db.course.common.dto.PageResult<RestaurantVO> listRestaurants(
            String cuisine, String city, String district, String keyword,
            Integer priceMin, Integer priceMax, String taste, String sort,
            int page, int size);

    /**
     * Get restaurant detail including categories.
     */
    RestaurantDetailVO getDetail(String restaurantId);

    /**
     * Get restaurant menu grouped by categories.
     */
    MenuVO getMenu(String restaurantId, String categoryId);

    /**
     * Get restaurant recommendations. If userId is provided, attempts
     * personalized recommendations from the crowd/ad platform;
     * falls back to popularity ranking otherwise.
     */
    List<RestaurantVO> getRecommendations(String userId, String city, String mealTime, int limit);

    /**
     * Get search suggestions for autocomplete.
     */
    List<String> getSuggestions(String keyword);
}
