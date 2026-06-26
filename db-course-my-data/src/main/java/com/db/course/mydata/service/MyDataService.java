package com.db.course.mydata.service;

import com.db.course.mydata.dto.ByStoreVO;
import com.db.course.mydata.dto.MyDataStatsVO;
import com.db.course.mydata.dto.TrendPointVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Aggregates per-student data-volume metrics from each shared middleware.
 *
 * <p>All public methods accept the raw student id (as received in the
 * {@code X-Student-Id} header) and validate it via {@link StudentIdValidator}
 * before doing anything with it. If validation fails, an
 * {@link IllegalArgumentException} is thrown and surfaced as HTTP 400 by
 * {@link com.db.course.mydata.controller.MyDataController}.
 *
 * <p>Resource naming (matches the global convention):
 * <pre>
 *   MySQL  db_course_crowd_&lt;id&gt;   (t_crowd_meta, t_job_run_stats)
 *   Redis  track:counter:total:&lt;id&gt;:&lt;yyyyMMdd&gt;
 *   HDFS   /db-course/&lt;id&gt;/
 *   Kafka  track-raw-&lt;id&gt;
 *   HBase  (row count via t_crowd_meta.user_count, no live count)
 * </pre>
 *
 * <p>Each external call is wrapped in try/catch so that one unreachable store
 * degrades gracefully (returns {@code -1} for that metric) rather than failing
 * the whole request — the dashboard should still render the stores that work.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MyDataService {

    private static final DateTimeFormatter YYYYMMDD = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final DateTimeFormatter ISO_DATE = DateTimeFormatter.ISO_LOCAL_DATE;

    /** JdbcTemplate configured against the shared MySQL instance (no default database; we qualify tables). */
    private final JdbcTemplate jdbcTemplate;

    /** Lazy bean; absent when no kafka bootstrap is configured. */
    @Autowired(required = false)
    private AdminClient kafkaAdminClient;

    @Value("${mysql.host:}")
    private String mysqlHost;

    @Value("${hdfs.nn-host:}")
    private String hdfsNnHost;

    @Value("${hdfs.nn-webhdfs-port:9870}")
    private int hdfsWebhdfsPort;

    private final StringRedisTemplate redisTemplate;

    /** Lazily created, re-used across requests; not thread-coupled. */
    private RestTemplate restTemplate;

    private RestTemplate restTemplate() {
        if (restTemplate == null) {
            restTemplate = new RestTemplate();
        }
        return restTemplate;
    }

    /** Snapshot of Kafka topic stats. {@code partitions<0} means describe failed. */
    private record KafkaStats(int partitions, long endOffsetSum) {
        static final KafkaStats UNAVAILABLE = new KafkaStats(-1, -1L);
    }

    // ------------------------------------------------------------------
    // Public API
    // ------------------------------------------------------------------

    /** GET /api/my-data/stats */
    public MyDataStatsVO getStats(String rawId) {
        String id = StudentIdValidator.requireValid(rawId);
        String db = "db_course_crowd_" + id;
        String today = LocalDate.now().format(YYYYMMDD);

        long crowdCount = queryCrowdCount(db);
        long totalUsers = queryTotalUsers(db);
        long flinkToday = queryFlinkProcessedToday(db);
        long redisToday = queryRedisToday(id, today);
        long hdfsBytes = queryHdfsBytes(id);
        KafkaStats kafka = queryKafkaStats(id);

        return MyDataStatsVO.builder()
                .todayEvents(redisToday)
                .crowdCount(crowdCount)
                .totalUsersInCrowds(totalUsers)
                .hdfsBytes(hdfsBytes)
                .kafkaMsgCount(kafka.endOffsetSum())
                .flinkProcessedToday(flinkToday)
                .build();
    }

    /** GET /api/my-data/trend?days=7 */
    public List<TrendPointVO> getTrend(String rawId, int days) {
        String id = StudentIdValidator.requireValid(rawId);
        String db = "db_course_crowd_" + id;
        int limit = Math.max(1, Math.min(days, 90));

        // Aggregate t_job_run_stats by DATE(run_time) for the last N days.
        // The DB is dynamic but id has been whitelist-validated, so concatenation
        // is safe (no quoting tricks possible with [a-z0-9_-]).
        String sql = "SELECT DATE(run_time) AS d, "
                + "       COALESCE(SUM(input_rows),0) AS input_rows, "
                + "       COALESCE(SUM(output_rows),0) AS output_rows, "
                + "       COUNT(*) AS job_runs "
                + "FROM " + db + ".t_job_run_stats "
                + "WHERE run_time >= DATE_SUB(CURDATE(), INTERVAL " + limit + " DAY) "
                + "GROUP BY DATE(run_time) "
                + "ORDER BY d ASC";

        try {
            return jdbcTemplate.query(sql, (rs, i) -> TrendPointVO.builder()
                    .date(rs.getString("d"))
                    .inputRows(rs.getLong("input_rows"))
                    .outputRows(rs.getLong("output_rows"))
                    .jobRuns(rs.getInt("job_runs"))
                    .build());
        } catch (Exception e) {
            log.warn("[my-data] trend query failed for db={}: {}", db, e.getMessage());
            return Collections.emptyList();
        }
    }

    /** GET /api/my-data/by-store */
    public ByStoreVO getByStore(String rawId) {
        String id = StudentIdValidator.requireValid(rawId);
        String db = "db_course_crowd_" + id;
        String today = LocalDate.now().format(YYYYMMDD);

        long crowdCount = queryCrowdCount(db);
        long totalUsers = queryTotalUsers(db);
        long hdfsBytes = queryHdfsBytes(id);
        KafkaStats kafka = queryKafkaStats(id);
        long redisToday = queryRedisToday(id, today);

        return ByStoreVO.builder()
                .mysql(ByStoreVO.MySqlDetail.builder()
                        .db(db)
                        .crowdCount(crowdCount)
                        .totalUsers(totalUsers)
                        .build())
                .hbase(ByStoreVO.HBaseDetail.builder()
                        .note("HBase row count is read from t_crowd_meta.user_count (written by Spark), not live count.")
                        .userCount(totalUsers)
                        .build())
                .hdfs(ByStoreVO.HdfsDetail.builder()
                        .path("/db-course/" + id + "/")
                        .bytes(hdfsBytes)
                        .gb(hdfsBytes < 0 ? -1.0 : Math.round((hdfsBytes / 1073741824.0) * 100.0) / 100.0)
                        .build())
                .kafka(ByStoreVO.KafkaDetail.builder()
                        .topic("track-raw-" + id)
                        .offset(kafka.endOffsetSum())
                        .partitions(kafka.partitions())
                        .build())
                .redis(ByStoreVO.RedisDetail.builder()
                        .key("track:counter:total:" + id + ":" + today)
                        .today(redisToday)
                        .build())
                .build();
    }

    // ------------------------------------------------------------------
    // Per-store readers (each degrades to -1 / safe default on failure)
    // ------------------------------------------------------------------

    private long queryCrowdCount(String db) {
        try {
            long c = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM " + db + ".t_crowd_meta", Long.class);
            return c < 0 ? 0 : c;
        } catch (Exception e) {
            log.warn("[my-data] crowd count failed for db={}: {}", db, e.getMessage());
            return 0L; // missing table = 0 crowds (student hasn't onboarded yet)
        }
    }

    private long queryTotalUsers(String db) {
        try {
            Long sum = jdbcTemplate.queryForObject(
                    "SELECT COALESCE(SUM(user_count),0) FROM " + db + ".t_crowd_meta", Long.class);
            return sum == null ? 0 : sum;
        } catch (Exception e) {
            log.warn("[my-data] total users query failed for db={}: {}", db, e.getMessage());
            return 0L;
        }
    }

    /**
     * Best-effort "Flink processed today" — sum of input_rows for jobs whose
     * name starts with "flink" and whose run_time is today. Returns -1 only if
     * the table genuinely cannot be read (vs. 0 if it can).
     */
    private long queryFlinkProcessedToday(String db) {
        try {
            Long sum = jdbcTemplate.queryForObject(
                    "SELECT COALESCE(SUM(input_rows),0) FROM " + db + ".t_job_run_stats "
                            + "WHERE job_name LIKE 'flink%' AND DATE(run_time) = CURDATE()",
                    Long.class);
            return sum == null ? 0 : sum;
        } catch (Exception e) {
            log.warn("[my-data] flink today query failed for db={}: {}", db, e.getMessage());
            return -1L;
        }
    }

    private long queryRedisToday(String id, String today) {
        if (redisTemplate == null) {
            return -1L;
        }
        try {
            String key = "track:counter:total:" + id + ":" + today;
            String val = redisTemplate.opsForValue().get(key);
            if (val == null || val.isEmpty()) {
                return 0L;
            }
            return Long.parseLong(val.trim());
        } catch (NumberFormatException nfe) {
            log.warn("[my-data] redis counter for id={} is not numeric", id);
            return 0L;
        } catch (Exception e) {
            log.warn("[my-data] redis read failed for id={}: {}", id, e.getMessage());
            return -1L;
        }
    }

    private long queryHdfsBytes(String id) {
        if (hdfsNnHost == null || hdfsNnHost.isEmpty()) {
            return -1L;
        }
        String url = String.format("http://%s:%d/webhdfs/v1/db-course/%s?op=GETCONTENTSUMMARY",
                hdfsNnHost, hdfsWebhdfsPort, id);
        try {
            // WebHDFS returns {"ContentSummary":{"length":N,...}}
            @SuppressWarnings("unchecked")
            Map<String, Object> resp = restTemplate().getForObject(url, Map.class);
            if (resp == null) {
                return -1L;
            }
            Object summary = resp.get("ContentSummary");
            if (!(summary instanceof Map)) {
                return -1L;
            }
            Object length = ((Map<?, ?>) summary).get("length");
            if (length instanceof Number) {
                return ((Number) length).longValue();
            }
            return -1L;
        } catch (Exception e) {
            log.warn("[my-data] WebHDFS content summary failed for id={} ({}): {}",
                    id, url, e.getMessage());
            return -1L;
        }
    }

    /**
     * Describe topic {@code track-raw-<id>}, then list latest (end) offsets of
     * each partition. Returns partition count + sum of end offsets.
     * {@link KafkaStats#UNAVAILABLE} when Kafka is unreachable / topic missing.
     */
    private KafkaStats queryKafkaStats(String id) {
        if (kafkaAdminClient == null) {
            return KafkaStats.UNAVAILABLE;
        }
        String topic = "track-raw-" + id;
        try {
            Map<String, TopicDescription> desc =
                    kafkaAdminClient.describeTopics(Collections.singletonList(topic))
                            .allTopicNames().get();
            TopicDescription td = desc.get(topic);
            if (td == null || td.partitions() == null || td.partitions().isEmpty()) {
                return KafkaStats.UNAVAILABLE;
            }
            Map<org.apache.kafka.common.TopicPartition,
                    org.apache.kafka.clients.admin.OffsetSpec> specs = new HashMap<>();
            for (TopicPartitionInfo p : td.partitions()) {
                specs.put(new org.apache.kafka.common.TopicPartition(topic, p.partition()),
                        org.apache.kafka.clients.admin.OffsetSpec.latest());
            }
            Map<org.apache.kafka.common.TopicPartition,
                    org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> offsets =
                    kafkaAdminClient.listOffsets(specs).all().get();
            long sum = 0;
            for (var info : offsets.values()) {
                sum += info.offset();
            }
            return new KafkaStats(td.partitions().size(), sum);
        } catch (Exception e) {
            log.warn("[my-data] kafka describe/listOffsets failed for topic {}: {}", topic, e.getMessage());
            return KafkaStats.UNAVAILABLE;
        }
    }
}
