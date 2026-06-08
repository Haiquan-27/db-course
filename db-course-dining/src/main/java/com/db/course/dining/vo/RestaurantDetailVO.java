package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.List;

/**
 * Restaurant detail VO with full info.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class RestaurantDetailVO {

    @JsonProperty("restaurant_id")
    private String restaurantId;

    private String name;

    @JsonProperty("cuisine_type")
    private String cuisineType;

    @JsonProperty("price_level")
    private Integer priceLevel;

    private String city;

    private String district;

    private String address;

    private String tags;

    @JsonProperty("avg_rating")
    private BigDecimal avgRating;

    @JsonProperty("is_open")
    private Boolean isOpen;

    private String description;

    @JsonProperty("opening_hours")
    private String openingHours;

    @JsonProperty("phone")
    private String phone;

    @JsonProperty("image_url")
    private String imageUrl;

    @JsonProperty("menu_categories")
    private List<MenuCategoryVO> menuCategories;

    /**
     * Simple category representation for restaurant detail menu overview.
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class MenuCategoryVO {
        @JsonProperty("category_id")
        private String categoryId;

        private String name;
    }
}
