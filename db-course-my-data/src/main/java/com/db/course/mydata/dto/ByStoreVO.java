package com.db.course.mydata.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Per-store detail returned by {@code GET /api/my-data/by-store}.
 *
 * <p>Each nested object reports the resolved resource name (so the student
 * can verify the naming convention) plus the metric we read. Numeric metrics
 * default to {@code -1} when the store is unreachable.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ByStoreVO {

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class MySqlDetail {
        /** Resolved database name, e.g. {@code db_course_crowd_t01}. */
        private String db;
        @JsonProperty("crowd_count")
        private long crowdCount;
        @JsonProperty("total_users")
        private long totalUsers;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class HBaseDetail {
        /** Spark writes {@code user_count} per crowd to {@code t_crowd_meta}; we read that, no real-time count. */
        private String note;
        @JsonProperty("user_count")
        private long userCount;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class HdfsDetail {
        /** Resolved HDFS path, e.g. {@code /db-course/t01}. */
        private String path;
        private long bytes;
        /** {@code bytes / 1024^3}, rounded; convenient for display. */
        private double gb;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class KafkaDetail {
        /** Resolved topic name, e.g. {@code track-raw-t01}. */
        private String topic;
        /** Sum of partition end offsets. {@code -1} if describe failed. */
        private long offset;
        /** Number of partitions; {@code -1} if describe failed. */
        private int partitions;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class RedisDetail {
        /** Resolved key, e.g. {@code track:counter:total:t01:20260626}. */
        private String key;
        /** Today's counter value; {@code -1} if Redis unavailable or key missing. */
        private long today;
    }

    private MySqlDetail mysql;
    private HBaseDetail hbase;
    private HdfsDetail hdfs;
    private KafkaDetail kafka;
    private RedisDetail redis;
}
