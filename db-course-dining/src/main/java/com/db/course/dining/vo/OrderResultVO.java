package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Order creation result VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderResultVO {

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("actual_amount")
    private BigDecimal actualAmount;

    @JsonProperty("create_time")
    private LocalDateTime createTime;
}
