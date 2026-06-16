package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.PageResult;
import com.db.course.dining.service.RestaurantService;
import com.db.course.dining.vo.MenuVO;
import com.db.course.dining.vo.RestaurantDetailVO;
import com.db.course.dining.vo.RestaurantVO;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * Restaurant API controller.
 */
@RestController
@RequestMapping("/api/v1/restaurants")
@RequiredArgsConstructor
public class RestaurantController {

    private final RestaurantService restaurantService;

    @GetMapping
    public ApiResponse<PageResult<RestaurantVO>> listRestaurants(
            @RequestParam(required = false) String cuisine,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String district,
            @RequestParam(required = false) String keyword,
            @RequestParam(required = false) String sort,
            @RequestParam(required = false, defaultValue = "1") int page,
            @RequestParam(required = false, defaultValue = "20") int size,
            @RequestParam(required = false) String mealTime,
            @RequestParam(required = false) Integer priceMin,
            @RequestParam(required = false) Integer priceMax,
            @RequestParam(required = false) String taste) {
        PageResult<RestaurantVO> result = restaurantService.listRestaurants(
                cuisine, city, district, keyword, priceMin, priceMax, taste, sort, page, size);
        return ApiResponse.ok(result);
    }

    @GetMapping("/{id}")
    public ApiResponse<RestaurantDetailVO> getRestaurant(@PathVariable("id") String id) {
        RestaurantDetailVO detail = restaurantService.getDetail(id);
        if (detail == null) {
            return ApiResponse.fail("Restaurant not found");
        }
        return ApiResponse.ok(detail);
    }

    @GetMapping("/{id}/menu")
    public ApiResponse<MenuVO> getMenu(
            @PathVariable("id") String id,
            @RequestParam(required = false) String categoryId) {
        MenuVO menu = restaurantService.getMenu(id, categoryId);
        return ApiResponse.ok(menu);
    }

    @GetMapping("/recommendations")
    public ApiResponse<List<RestaurantVO>> getRecommendations(
            @RequestParam(required = false) String userId,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String mealTime,
            @RequestParam(required = false, defaultValue = "20") int limit) {
        List<RestaurantVO> list = restaurantService.getRecommendations(userId, city, mealTime, limit);
        return ApiResponse.ok(list);
    }

    @GetMapping("/search/suggestions")
    public ApiResponse<List<String>> getSuggestions(@RequestParam String keyword) {
        List<String> suggestions = restaurantService.getSuggestions(keyword);
        return ApiResponse.ok(suggestions);
    }

    @GetMapping("/search")
    public ApiResponse<PageResult<RestaurantVO>> searchRestaurants(
            @RequestParam(required = false) String keyword,
            @RequestParam(required = false) String cuisine,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String district,
            @RequestParam(required = false) String sort,
            @RequestParam(required = false, defaultValue = "1") int page,
            @RequestParam(required = false, defaultValue = "20") int size,
            @RequestParam(required = false) String mealTime,
            @RequestParam(required = false) Integer priceMin,
            @RequestParam(required = false) Integer priceMax,
            @RequestParam(required = false) String taste) {
        PageResult<RestaurantVO> result = restaurantService.listRestaurants(
                cuisine, city, district, keyword, priceMin, priceMax, taste, sort, page, size);
        return ApiResponse.ok(result);
    }
}
