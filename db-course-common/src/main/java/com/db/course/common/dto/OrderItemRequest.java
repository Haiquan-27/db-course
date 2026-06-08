package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;

/**
 * Order item request DTO for creating an order.
 */
@Data
public class OrderItemRequest {

    @NotBlank(message = "dish_id is required")
    @JsonProperty("dish_id")
    private String dishId;

    @JsonProperty("sku_id")
    private String skuId;

    @Min(value = 1, message = "quantity must be at least 1")
    private Integer quantity;
}
