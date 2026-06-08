package com.db.course.crowd;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * System B: Crowd Packet Advertising Platform.
 * <p>
 * SpringBoot application with @Profile-based storage backend switching.
 * Default profile: hbase. Switch via application.yml spring.profiles.active.
 * <p>
 * Profiles:
 * <ul>
 *   <li><b>hbase</b> — HBase for crowd packet storage (default)</li>
 *   <li><b>mysql</b> — MySQL for crowd packet storage (comparison baseline)</li>
 *   <li><b>neo4j</b> — Neo4j for graph-based crowd expansion</li>
 *   <li><b>mysql-graph</b> — MySQL recursive CTE for graph expansion (comparison)</li>
 *   <li><b>mongo</b> — MongoDB for ad creative storage</li>
 *   <li><b>mysql-json</b> — MySQL JSON columns for ad creative storage (comparison)</li>
 * </ul>
 */
@SpringBootApplication
@EnableScheduling
public class CrowdApplication {

    public static void main(String[] args) {
        SpringApplication.run(CrowdApplication.class, args);
    }
}
