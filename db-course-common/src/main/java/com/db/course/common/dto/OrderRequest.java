package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import lombok.Data;

import java.util.List;

/**
 * Order creation request DTO.
 */
@Data
public class OrderRequest {

    @NotBlank(message = "restaurant_id is required")
    @JsonProperty("restaurant_id")
    private String restaurantId;

    @NotBlank(message = "device_id is required")
    @JsonProperty("device_id")
    private String deviceId;

    @NotEmpty(message = "items must not be empty")
    @Valid
    private List<OrderItemRequest> items;

    private String remark;

    @JsonProperty("address_id")
    private String addressId;
}
