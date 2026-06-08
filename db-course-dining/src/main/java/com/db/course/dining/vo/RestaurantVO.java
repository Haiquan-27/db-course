package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * Restaurant list item VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class RestaurantVO {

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
}
