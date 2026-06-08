package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * Response DTO for crowd packet query API.
 * Includes crowd metadata, paginated user list, and the storage backend identifier.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CrowdQueryResponse {

    @JsonProperty("crowd_id")
    private String crowdId;

    private String name;

    @JsonProperty("user_count")
    private Long userCount;

    private List<CrowdUserVO> users;

    private String backend;
}
