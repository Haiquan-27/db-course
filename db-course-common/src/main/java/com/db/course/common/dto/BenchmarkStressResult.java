package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * Result DTO for the stress-test endpoint. Contains latency percentile stats
 * (P50/P95/P99) and a coarse latency histogram.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BenchmarkStressResult {

    @JsonProperty("backend")
    private String backend;

    @JsonProperty("iterations")
    private int iterations;

    @JsonProperty("errors")
    private int errors;

    @JsonProperty("p50_ms")
    private double p50;

    @JsonProperty("p95_ms")
    private double p95;

    @JsonProperty("p99_ms")
    private double p99;

    @JsonProperty("min_ms")
    private double min;

    @JsonProperty("max_ms")
    private double max;

    @JsonProperty("avg_ms")
    private double avg;

    @JsonProperty("stddev_ms")
    private double stddev;

    @JsonProperty("histogram")
    private Map<String, Integer> histogram;
}
