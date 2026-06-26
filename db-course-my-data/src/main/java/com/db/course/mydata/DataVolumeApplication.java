package com.db.course.mydata;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Lightweight read-only data-volume aggregation service.
 *
 * <p>Exposes endpoints under {@code /api/my-data/*} that aggregate, per
 * student id (read from the {@code X-Student-Id} request header), the data
 * the student has loaded into each shared middleware:
 *
 * <ul>
 *   <li>MySQL — {@code db_course_crowd_<id>.t_crowd_meta} / {@code t_job_run_stats}</li>
 *   <li>Redis — {@code track:counter:total:<id>:<dt>}</li>
 *   <li>HDFS — WebHDFS {@code ContentSummary} of {@code /db-course/<id>/}</li>
 *   <li>Kafka — sum of partition end offsets of topic {@code track-raw-<id>}</li>
 *   <li>HBase — read {@code user_count} from {@code t_crowd_meta} (no real-time count)</li>
 * </ul>
 *
 * <p>Identity is purely a frontend-entered id; there is no auth. The id is
 * validated against {@code ^[a-z0-9_-]+$} <em>before</em> being interpolated
 * into any SQL / path / topic name to prevent injection.
 */
@SpringBootApplication
public class DataVolumeApplication {

    public static void main(String[] args) {
        SpringApplication.run(DataVolumeApplication.class, args);
    }
}
