package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.math.BigDecimal;

/**
 * Order item (line item) entity mapping to t_order_item table.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class OrderItem {

    @JsonProperty("item_id")
    private String itemId;

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("dish_id")
    private String dishId;

    @JsonProperty("dish_name")
    private String dishName;

    @JsonProperty("sku_id")
    private String skuId;

    @JsonProperty("spec_desc")
    private String specDesc;

    private Integer quantity;

    @JsonProperty("unit_price")
    private BigDecimal unitPrice;
}
