package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;

/**
 * Request DTO for graph-based crowd expansion.
 */
@Data
public class ExpandRequest {

    @NotBlank(message = "seed_crowd_id is required")
    @JsonProperty("seed_crowd_id")
    private String seedCrowdId;

    @Min(value = 1, message = "expand_depth must be at least 1")
    @JsonProperty("expand_depth")
    private int expandDepth;

    @JsonProperty("expand_type")
    private String expandType;

    @Min(value = 1, message = "limit must be at least 1")
    private int limit;
}
