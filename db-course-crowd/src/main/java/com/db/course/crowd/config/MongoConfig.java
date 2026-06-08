package com.db.course.crowd.config;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.bson.UuidRepresentation;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * MongoDB client configuration.
 * <p>
 * Creates {@link MongoClient} and {@link MongoDatabase} beans when
 * {@code crowd.ad-store=mongo}. The client is thread-safe and should
 * be shared across the application.
 */
@Slf4j
@Configuration
@ConditionalOnProperty(name = "crowd.ad-store", havingValue = "mongo")
public class MongoConfig {

    @Value("${mongodb.uri:mongodb://localhost:27017}")
    private String uri;

    @Value("${mongodb.database:db_course_crowd}")
    private String databaseName;

    private MongoClient mongoClient;

    /**
     * Create a MongoDB client bean.
     */
    @Bean(destroyMethod = "close")
    public MongoClient mongoClient() {
        MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(uri))
                .uuidRepresentation(UuidRepresentation.STANDARD)
                .applyToConnectionPoolSettings(builder -> {
                    builder.maxSize(20);
                    builder.minSize(5);
                    builder.maxWaitTime(5000, java.util.concurrent.TimeUnit.MILLISECONDS);
                })
                .build();

        this.mongoClient = MongoClients.create(settings);
        log.info("MongoDB client created for URI: {}", uri);
        return this.mongoClient;
    }

    /**
     * Create a MongoDatabase bean pointing to the configured database.
     */
    @Bean
    public MongoDatabase mongoDatabase(MongoClient mongoClient) {
        MongoDatabase database = mongoClient.getDatabase(databaseName);
        log.info("MongoDB database resolved: {}", databaseName);
        return database;
    }

    /**
     * Clean shutdown of the MongoDB client.
     */
    @PreDestroy
    public void cleanup() {
        if (this.mongoClient != null) {
            try {
                this.mongoClient.close();
                log.info("MongoDB client closed successfully");
            } catch (Exception e) {
                log.error("Error closing MongoDB client: {}", e.getMessage(), e);
            }
        }
    }
}
