package com.db.course.crowd.config;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;

/**
 * HBase client configuration.
 * <p>
 * Creates an HBase {@link Connection} bean when {@code crowd.storage=hbase}.
 * The connection is managed by Spring and cleaned up via {@link PreDestroy}
 * when the application context is closed.
 */
@Slf4j
@Configuration
@ConditionalOnProperty(name = "crowd.storage", havingValue = "hbase")
public class HBaseConfig {

    @Value("${hbase.zookeeper.quorum:localhost}")
    private String zookeeperQuorum;

    private Connection hbaseConnection;

    /**
     * Create and return a singleton HBase Connection bean.
     * Connection is thread-safe and should be shared across the application.
     */
    @Bean(destroyMethod = "close")
    public Connection hbaseConnection() {
        try {
            org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration();
            conf.set("hbase.zookeeper.quorum", zookeeperQuorum);
            conf.set("hbase.client.retries.number", "3");
            conf.set("hbase.rpc.timeout", "10000");
            conf.set("hbase.client.operation.timeout", "10000");
            conf.set("hbase.client.scanner.timeout.period", "30000");

            this.hbaseConnection = ConnectionFactory.createConnection(conf);
            log.info("HBase connection established to zookeeper quorum: {}", zookeeperQuorum);
            return this.hbaseConnection;

        } catch (IOException e) {
            log.error("Failed to create HBase connection: {}", e.getMessage(), e);
            throw new RuntimeException("HBase connection failed", e);
        }
    }

    /**
     * Clean shutdown of the HBase connection when the application context is closed.
     */
    @PreDestroy
    public void cleanup() {
        if (this.hbaseConnection != null && !this.hbaseConnection.isClosed()) {
            try {
                this.hbaseConnection.close();
                log.info("HBase connection closed successfully");
            } catch (IOException e) {
                log.error("Error closing HBase connection: {}", e.getMessage(), e);
            }
        }
    }
}
