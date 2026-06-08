package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.List;

/**
 * Menu item detail VO with SKUs.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class MenuItemDetailVO {

    @JsonProperty("dish_id")
    private String dishId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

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

    @JsonProperty("sales_count")
    private Integer salesCount;

    @JsonProperty("like_count")
    private Integer likeCount;

    @JsonProperty("is_recommended")
    private Boolean isRecommended;

    @JsonProperty("is_available")
    private Boolean isAvailable;

    private List<SkuVO> skus;

    /**
     * SKU variant representation.
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class SkuVO {
        @JsonProperty("sku_id")
        private String skuId;

        @JsonProperty("spec_name")
        private String specName;

        @JsonProperty("price_delta")
        private BigDecimal priceDelta;
    }
}
