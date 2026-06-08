package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.math.BigDecimal;

/**
 * Menu SKU (specification) entity mapping to t_menu_sku table.
 * Represents size/spice-level variants of a dish with price deltas.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class MenuSku {

    @JsonProperty("sku_id")
    private String skuId;

    @JsonProperty("dish_id")
    private String dishId;

    @JsonProperty("spec_name")
    private String specName;

    @JsonProperty("price_delta")
    private BigDecimal priceDelta;
}
