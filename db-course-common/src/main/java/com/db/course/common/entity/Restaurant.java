package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Restaurant entity mapping to t_restaurant table.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class Restaurant {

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

    private BigDecimal latitude;

    private BigDecimal longitude;

    @JsonProperty("is_open")
    private Boolean isOpen;

    @JsonProperty("create_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime createTime;
}
