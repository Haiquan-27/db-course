package com.db.course.analytics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Serving API for the {@code dining-user-behavior} dataset.
 *
 * <p>Two query paths, deliberately kept apart so the difference is measurable:
 * <ul>
 *   <li><b>Pre-aggregated (milliseconds)</b> — Spark has already rolled the dataset down
 *       into the ADS tables; this API reads them from MySQL with Redis in front. Everything
 *       that does not depend on a specific user goes down this path.</li>
 *   <li><b>Point query (seconds)</b> — questions about one user are not pre-computable, so
 *       they are translated into Spark SQL and executed against the Spark Thrift Server
 *       (DWS/DWD in Hive). See {@code SparkQueryService}.</li>
 * </ul>
 */
@SpringBootApplication
@EnableScheduling
public class AnalyticsApplication {

    public static void main(String[] args) {
        SpringApplication.run(AnalyticsApplication.class, args);
    }
}
