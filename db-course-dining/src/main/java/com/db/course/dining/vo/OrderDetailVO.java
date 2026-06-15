package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Order detail VO with items.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderDetailVO {

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    @JsonProperty("restaurant_name")
    private String restaurantName;

    @JsonProperty("total_amount")
    private BigDecimal totalAmount;

    @JsonProperty("discount_amount")
    private BigDecimal discountAmount;

    @JsonProperty("actual_amount")
    private BigDecimal actualAmount;

    private String status;

    private String remark;

    @JsonProperty("create_time")
    private LocalDateTime createTime;

    @JsonProperty("pay_time")
    private LocalDateTime payTime;

    @JsonProperty("complete_time")
    private LocalDateTime completeTime;

    private List<OrderItemVO> items;

    /**
     * Order item detail.
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItemVO {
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
}
