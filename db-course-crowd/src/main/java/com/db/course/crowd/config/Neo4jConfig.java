package com.db.course.crowd.config;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Neo4j Java Driver configuration.
 * <p>
 * Creates a {@link Driver} bean when {@code crowd.graph=neo4j}.
 * The driver manages a connection pool to the Neo4j server and is
 * thread-safe.
 */
@Slf4j
@Configuration
@ConditionalOnProperty(name = "crowd.graph", havingValue = "neo4j")
public class Neo4jConfig {

    @Value("${neo4j.uri:bolt://localhost:7687}")
    private String uri;

    @Value("${neo4j.username:neo4j}")
    private String username;

    @Value("${neo4j.password:neo4j}")
    private String password;

    private Driver neo4jDriver;

    /**
     * Create a Neo4j Java Driver bean with basic authentication.
     */
    @Bean(destroyMethod = "close")
    public Driver neo4jDriver() {
        this.neo4jDriver = GraphDatabase.driver(
                uri,
                AuthTokens.basic(username, password));
        log.info("Neo4j driver created for URI: {}", uri);

        // Verify connectivity
        try {
            this.neo4jDriver.verifyConnectivity();
            log.info("Neo4j connectivity verified successfully");
        } catch (Exception e) {
            log.warn("Neo4j connectivity check failed (driver still created): {}", e.getMessage());
        }

        return this.neo4jDriver;
    }

    /**
     * Clean shutdown of the Neo4j driver connection pool.
     */
    @PreDestroy
    public void cleanup() {
        if (this.neo4jDriver != null) {
            try {
                this.neo4jDriver.close();
                log.info("Neo4j driver closed successfully");
            } catch (Exception e) {
                log.error("Error closing Neo4j driver: {}", e.getMessage(), e);
            }
        }
    }
}
