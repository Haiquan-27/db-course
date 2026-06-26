package com.db.course.mydata.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Top-level overview returned by {@code GET /api/my-data/stats}.
 *
 * <p>All numeric fields default to {@code 0}; {@code -1} means the underlying
 * store was unreachable (e.g. WebHDFS down, Kafka AdminClient timed out) so the
 * frontend can render "N/A" instead of misleading zeros.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MyDataStatsVO {

    /** Today's track event count from Redis key {@code track:counter:total:<id>:<today>}. */
    @JsonProperty("today_events")
    private long todayEvents;

    /** Number of crowd packets in {@code db_course_crowd_<id>.t_crowd_meta}. */
    @JsonProperty("crowd_count")
    private long crowdCount;

    /** Sum of {@code user_count} across all rows of {@code t_crowd_meta} (a.k.a. HBase row count). */
    @JsonProperty("total_users_in_crowds")
    private long totalUsersInCrowds;

    /** Total bytes used under {@code /db-course/<id>/} on HDFS (from WebHDFS ContentSummary). */
    @JsonProperty("hdfs_bytes")
    private long hdfsBytes;

    /** Total produced messages in Kafka topic {@code track-raw-<id>} (sum of partition end offsets). */
    @JsonProperty("kafka_msg_count")
    private long kafkaMsgCount;

    /**
     * Total rows processed by Flink today — best-effort, sourced from
     * {@code t_job_run_stats} rows where {@code job_name} starts with {@code flink}.
     * {@code -1} if the table cannot be read.
     */
    @JsonProperty("flink_processed_today")
    private long flinkProcessedToday;
}
