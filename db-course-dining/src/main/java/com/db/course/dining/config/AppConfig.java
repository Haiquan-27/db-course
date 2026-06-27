package com.db.course.dining.config;

import com.db.course.common.entity.SnowflakeIdGenerator;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

/**
 * Application-level bean configuration.
 * Creates the SnowflakeIdGenerator bean from properties.
 */
@Configuration
public class AppConfig {

    @Value("${snowflake.worker-id:1}")
    private long workerId;

    @Value("${snowflake.datacenter-id:0}")
    private long datacenterId;

    @Bean
    public RestTemplate restTemplate(CrowdHeaderPropagator propagator) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(2000);
        factory.setReadTimeout(3000);
        RestTemplate rt = new RestTemplate(factory);
        rt.getInterceptors().add(propagator);
        return rt;
    }

    @Bean
    public SnowflakeIdGenerator snowflakeIdGenerator() {
        // Combine datacenter-id and worker-id into a single worker ID
        // datacenter-id takes the upper bits, worker-id the lower bits
        long combinedWorkerId = (datacenterId << 5) | (workerId & 0x1F);
        return new SnowflakeIdGenerator(combinedWorkerId);
    }
}
