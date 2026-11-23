package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * One row per Spark/Flink job execution. Written by Spark jobs at the end of
 * each run via JDBC into {@code db_course_crowd.t_job_run_stats}, and served to
 * the crowd dashboard as pipeline run history.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class JobRunStats {

    private Long id;

    @JsonProperty("job_name")
    private String jobName;

    /** Partition date string yyyyMMdd, may be null. */
    private String dt;

    @JsonProperty("input_rows")
    private Long inputRows;

    @JsonProperty("output_rows")
    private Long outputRows;

    /** Target storage backend the job wrote to: hive / hbase / mysql / etc. */
    @JsonProperty("target_store")
    private String targetStore;

    @JsonProperty("duration_ms")
    private Long durationMs;

    @JsonProperty("summary_json")
    private String summaryJson;

    @JsonProperty("run_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime runTime;
}
