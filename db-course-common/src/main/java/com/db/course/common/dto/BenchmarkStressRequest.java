package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Request DTO for the stress-test endpoint. {@code backend} is injected via the
 * X-Storage-Backend HTTP header by the controller, not bound from JSON body.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BenchmarkStressRequest {

    private String backend;  // 由 header 注入，不从 body 读

    @JsonProperty("crowd_id")
    private String crowdId;

    @JsonProperty("user_id")
    private String userId;

    @Builder.Default
    @JsonProperty("iterations")
    private int iterations = 10;

    /** 定向投放压测用:城市(targeting.cities 过滤),可空。 */
    @JsonProperty("city")
    private String city;

    /** 定向投放压测用:餐段(targeting.meal_times 过滤),可空。 */
    @JsonProperty("meal_time")
    private String mealTime;
}
