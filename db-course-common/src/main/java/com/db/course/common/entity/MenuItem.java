package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.math.BigDecimal;

/**
 * Menu item (dish) entity mapping to t_menu_item table.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class MenuItem {

    @JsonProperty("dish_id")
    private String dishId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    @JsonProperty("category_id")
    private String categoryId;

    private String name;

    @JsonProperty("image_url")
    private String imageUrl;

    private BigDecimal price;

    @JsonProperty("original_price")
    private BigDecimal originalPrice;

    private String description;

    private String tags;

    @JsonProperty("taste_tags")
    private String tasteTags;

    @JsonProperty("cuisine_tag")
    private String cuisineTag;

    @JsonProperty("meal_time_tag")
    private String mealTimeTag;

    @JsonProperty("scene_tag")
    private String sceneTag;

    @JsonProperty("sales_count")
    private Integer salesCount;

    @JsonProperty("like_count")
    private Integer likeCount;

    @JsonProperty("is_recommended")
    private Boolean isRecommended;

    @JsonProperty("is_available")
    private Boolean isAvailable;

    @JsonProperty("sort_order")
    private Integer sortOrder;
}
