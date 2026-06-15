package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BenchmarkHistory {

    private Long id;

    @JsonProperty("crowd_id")
    private String crowdId;

    private String backend;

    private String operation;

    @JsonProperty("latency_ms")
    private Long latencyMs;

    @JsonProperty("summary_json")
    private String summaryJson;

    @JsonProperty("run_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime runTime;
}
