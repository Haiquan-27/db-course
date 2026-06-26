package com.db.course.mydata.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * One day in the per-day data-volume trend returned by
 * {@code GET /api/my-data/trend?days=N}.
 *
 * <p>Sourced by aggregating {@code t_job_run_stats} (per-student MySQL
 * {@code db_course_crowd_<id>}) by {@code DATE(run_time)}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TrendPointVO {

    /** Calendar day in {@code yyyy-MM-dd}. Acts as the x-axis category. */
    private String date;

    /** Sum of {@code input_rows} across jobs that day. */
    @JsonProperty("input_rows")
    private long inputRows;

    /** Sum of {@code output_rows} across jobs that day. */
    @JsonProperty("output_rows")
    private long outputRows;

    /** Number of job runs that day. */
    @JsonProperty("job_runs")
    private int jobRuns;
}
