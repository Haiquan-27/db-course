package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Order list item VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderVO {

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    @JsonProperty("restaurant_name")
    private String restaurantName;

    @JsonProperty("total_amount")
    private BigDecimal totalAmount;

    @JsonProperty("actual_amount")
    private BigDecimal actualAmount;

    private String status;

    @JsonProperty("item_count")
    private Integer itemCount;

    @JsonProperty("create_time")
    private LocalDateTime createTime;
}
