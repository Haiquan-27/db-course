package com.db.course.dining.service.impl.scan;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.MenuItem;
import com.db.course.common.entity.Restaurant;
import com.db.course.dining.mapper.MenuCategoryMapper;
import com.db.course.dining.mapper.MenuItemMapper;
import com.db.course.dining.mapper.RestaurantMapper;
import com.db.course.dining.service.RestaurantService;
import com.db.course.dining.vo.MenuItemVO;
import com.db.course.dining.vo.MenuVO;
import com.db.course.dining.vo.RestaurantDetailVO;
import com.db.course.dining.vo.RestaurantVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 纯 MySQL 实现（无 Redis 缓存）—— nocached 维度。
 * 原始 RestaurantServiceImpl 逻辑搬入此处（含调 crowd 推荐的回源逻辑）。
 */
@Slf4j
@Service
@StorageBackend("nocached")
@RequiredArgsConstructor
public class RestaurantServiceScanImpl implements RestaurantService {

    private final RestaurantMapper restaurantMapper;
    private final MenuItemMapper menuItemMapper;
    private final MenuCategoryMapper menuCategoryMapper;
    private final RestTemplate restTemplate;

    @Value("${crowd.api.base-url:http://localhost:8081}")
    private String crowdApiBaseUrl;

    @Override
    public PageResult<RestaurantVO> listRestaurants(String cuisine, String city, String district,
                                                     String keyword, Integer priceMin, Integer priceMax,
                                                     String taste, String sort, int page, int size) {
        int offset = (page - 1) * size;
        long total = restaurantMapper.countByFilters(cuisine, city, district, keyword,
                priceMin, priceMax, taste);
        if (total == 0) {
            return PageResult.empty();
        }
        List<Restaurant> restaurants = restaurantMapper.selectPage(cuisine, city, district, keyword,
                priceMin, priceMax, taste, sort, offset, size);
        List<RestaurantVO> list = restaurants.stream()
                .map(this::toRestaurantVO)
                .collect(Collectors.toList());
        return PageResult.of(total, list);
    }

    @Override
    public RestaurantDetailVO getDetail(String restaurantId) {
        Restaurant r = restaurantMapper.selectById(restaurantId);
        if (r == null) {
            return null;
        }
        RestaurantDetailVO vo = new RestaurantDetailVO();
        vo.setRestaurantId(r.getRestaurantId());
        vo.setName(r.getName());
        vo.setCuisineType(r.getCuisineType());
        vo.setPriceLevel(r.getPriceLevel());
        vo.setCity(r.getCity());
        vo.setDistrict(r.getDistrict());
        vo.setAddress(r.getAddress());
        vo.setTags(r.getTags());
        vo.setAvgRating(r.getAvgRating());
        vo.setIsOpen(r.getIsOpen());

        List<RestaurantDetailVO.MenuCategoryVO> categoryVOs =
                menuCategoryMapper.selectByRestaurantId(restaurantId).stream()
                        .map(c -> new RestaurantDetailVO.MenuCategoryVO(c.getCategoryId(), c.getName()))
                        .collect(Collectors.toList());
        vo.setMenuCategories(categoryVOs);
        return vo;
    }

    @Override
    public MenuVO getMenu(String restaurantId, String categoryId) {
        List<MenuItem> items;
        if (categoryId != null && !categoryId.isEmpty()) {
            items = menuItemMapper.selectByRestaurantAndCategory(restaurantId, categoryId);
        } else {
            items = menuItemMapper.selectByRestaurantId(restaurantId);
        }

        List<MenuVO.CategoryVO> categories =
                menuCategoryMapper.selectByRestaurantId(restaurantId).stream()
                        .map(cat -> {
                            List<MenuItemVO> dishVOs = items.stream()
                                    .filter(item -> cat.getCategoryId().equals(item.getCategoryId()))
                                    .map(this::toMenuItemVO)
                                    .collect(Collectors.toList());
                            return new MenuVO.CategoryVO(
                                    cat.getCategoryId(), cat.getName(),
                                    cat.getSortOrder(), dishVOs);
                        })
                        .collect(Collectors.toList());

        List<MenuItemVO> allItems = items.stream()
                .map(this::toMenuItemVO)
                .collect(Collectors.toList());

        MenuVO menuVO = new MenuVO();
        menuVO.setCategories(categories);
        menuVO.setItems(allItems);
        return menuVO;
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<RestaurantVO> getRecommendations(String userId, String city, String mealTime, int limit) {
        // 个性化推荐由 crowd 平台提供，按用户不同 —— 不缓存，每次都穿到 crowd
        if (userId != null && !userId.isEmpty()) {
            try {
                StringBuilder urlBuilder = new StringBuilder(crowdApiBaseUrl)
                        .append("/api/rec/{userId}?limit={limit}");
                if (city != null && !city.isEmpty()) {
                    urlBuilder.append("&city={city}");
                }
                if (mealTime != null && !mealTime.isEmpty()) {
                    urlBuilder.append("&mealTime={mealTime}");
                }

                ApiResponse<?> response;
                if (city != null && !city.isEmpty() && mealTime != null && !mealTime.isEmpty()) {
                    response = restTemplate.getForObject(
                            urlBuilder.toString(), ApiResponse.class, userId, limit, city, mealTime);
                } else if (city != null && !city.isEmpty()) {
                    response = restTemplate.getForObject(
                            urlBuilder.toString(), ApiResponse.class, userId, limit, city);
                } else if (mealTime != null && !mealTime.isEmpty()) {
                    response = restTemplate.getForObject(
                            urlBuilder.toString(), ApiResponse.class, userId, limit, mealTime);
                } else {
                    response = restTemplate.getForObject(
                            urlBuilder.toString(), ApiResponse.class, userId, limit);
                }

                if (response != null && response.getCode() == 0 && response.getData() != null) {
                    List<Map<String, Object>> recs = (List<Map<String, Object>>) response.getData();
                    if (recs != null && !recs.isEmpty()) {
                        log.info("Got {} personalized recs from System B for userId={}", recs.size(), userId);
                        return recs.stream()
                                .map(m -> {
                                    Object id = m.get("restaurant_id");
                                    return id == null ? null : restaurantMapper.selectById(id.toString());
                                })
                                .filter(r -> r != null)
                                .map(this::toRestaurantVO)
                                .collect(Collectors.toList());
                    }
                }
            } catch (Exception e) {
                log.warn("Failed to get personalized recs from System B, falling back to popularity: {}",
                        e.getMessage());
            }
        }

        // 回源：人气排序
        List<Restaurant> restaurants = restaurantMapper.selectRecommendations(city, limit);
        return restaurants.stream()
                .map(this::toRestaurantVO)
                .collect(Collectors.toList());
    }

    @Override
    public List<String> getSuggestions(String keyword) {
        if (keyword == null || keyword.trim().isEmpty()) {
            return Collections.emptyList();
        }
        return restaurantMapper.selectSuggestions(keyword.trim());
    }

    private RestaurantVO toRestaurantVO(Restaurant r) {
        RestaurantVO vo = new RestaurantVO();
        vo.setRestaurantId(r.getRestaurantId());
        vo.setName(r.getName());
        vo.setCuisineType(r.getCuisineType());
        vo.setPriceLevel(r.getPriceLevel());
        vo.setCity(r.getCity());
        vo.setDistrict(r.getDistrict());
        vo.setAddress(r.getAddress());
        vo.setTags(r.getTags());
        vo.setAvgRating(r.getAvgRating());
        vo.setIsOpen(r.getIsOpen());
        return vo;
    }

    private MenuItemVO toMenuItemVO(MenuItem item) {
        MenuItemVO vo = new MenuItemVO();
        vo.setDishId(item.getDishId());
        vo.setName(item.getName());
        vo.setImageUrl(item.getImageUrl());
        vo.setPrice(item.getPrice());
        vo.setOriginalPrice(item.getOriginalPrice());
        vo.setDescription(item.getDescription());
        vo.setTags(item.getTags());
        vo.setSalesCount(item.getSalesCount());
        vo.setLikeCount(item.getLikeCount());
        vo.setIsRecommended(item.getIsRecommended());
        vo.setCategoryId(item.getCategoryId());
        return vo;
    }
}
