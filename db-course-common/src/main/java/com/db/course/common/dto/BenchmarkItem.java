package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * A single benchmark measurement item comparing storage backend performance.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BenchmarkItem {

    private String backend;

    private String operation;

    private Integer page;

    private Integer size;

    @JsonProperty("latency_ms")
    private Long latencyMs;

    private String status;
}
