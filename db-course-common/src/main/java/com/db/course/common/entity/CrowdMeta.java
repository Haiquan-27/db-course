package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * Crowd packet metadata entity mapping to t_crowd_meta table.
 * Describes a computed crowd (user segment) in the advertising system.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class CrowdMeta {

    @JsonProperty("crowd_id")
    private String crowdId;

    private String name;

    private String description;

    private String dimensions;

    @JsonProperty("user_count")
    private Long userCount;

    @JsonProperty("gen_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime genTime;

    @JsonProperty("expire_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime expireTime;

    @JsonProperty("storage_type")
    private String storageType;

    @JsonProperty("freshness_score")
    private Double freshnessScore;
}
