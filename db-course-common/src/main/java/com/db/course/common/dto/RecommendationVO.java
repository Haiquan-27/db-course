package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Value object representing a single ALS-generated restaurant recommendation.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RecommendationVO {

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    @JsonProperty("predicted_rating")
    private Double predictedRating;

    @JsonProperty("rank")
    private Integer rank;

    /** Signal origin: "behavior", "crowd_aug", or "mixed" */
    @JsonProperty("data_source")
    private String dataSource;

    @JsonProperty("model_version")
    private String modelVersion;

    @JsonProperty("rec_gen_date")
    private String recGenDate;
}
