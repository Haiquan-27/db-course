package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.math.BigDecimal;

/**
 * Advertiser entity mapping to t_advertiser table.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class Advertiser {

    @JsonProperty("advertiser_id")
    private String advertiserId;

    private String name;

    private String brand;

    @JsonProperty("restaurant_ids")
    private String restaurantIds;

    private BigDecimal balance;

    private Integer status;
}
