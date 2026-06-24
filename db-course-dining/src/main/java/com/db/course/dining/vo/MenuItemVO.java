package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * Menu item list VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class MenuItemVO {

    @JsonProperty("dish_id")
    private String dishId;

    private String name;

    @JsonProperty("image_url")
    private String imageUrl;

    private BigDecimal price;

    @JsonProperty("original_price")
    private BigDecimal originalPrice;

    private String description;

    private String tags;

    @JsonProperty("sales_count")
    private Integer salesCount;

    @JsonProperty("like_count")
    private Integer likeCount;

    @JsonProperty("is_recommended")
    private Boolean isRecommended;

    @JsonProperty("category_id")
    private String categoryId;

    @JsonProperty("category_name")
    private String categoryName;

    @JsonProperty("restaurant_id")
    private String restaurantId;
}
