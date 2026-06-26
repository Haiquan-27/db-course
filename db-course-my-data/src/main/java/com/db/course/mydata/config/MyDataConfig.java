package com.db.course.mydata.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

/**
 * Spring config for the data-volume service.
 *
 * <p>Kafka {@link AdminClient} is created lazily as a singleton bean, but only
 * when {@code kafka.bootstrap-servers} is provided. Creating an AdminClient is
 * relatively heavy (it spawns I/O threads and opens TCP connections), so we
 * avoid constructing one when the operator hasn't configured Kafka — the
 * service will then return {@code -1} for Kafka metrics instead of failing
 * startup.
 */
@Configuration
public class MyDataConfig {

    @Value("${kafka.bootstrap-servers:}")
    private String kafkaBootstrap;

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = "kafka.bootstrap-servers")
    public AdminClient kafkaAdminClient() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrap);
        // Short timeouts so an unreachable cluster degrades to "-1" quickly
        // rather than holding the request thread.
        cfg.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        cfg.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        cfg.put(AdminClientConfig.CLIENT_ID_CONFIG, "data-volume-api");
        return AdminClient.create(cfg);
    }
}
