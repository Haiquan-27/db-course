package com.db.course.crowd.config;

import com.db.course.crowd.service.AdCreativeReadService;
import com.db.course.crowd.service.CrowdQueryService;
import com.db.course.crowd.service.GraphQueryService;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.mockito.Mockito;
import org.neo4j.driver.Driver;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Collections;
import java.util.Iterator;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Test infrastructure configuration providing mock beans for external
 * storage backends (HBase, Neo4j, MongoDB, Redis) used by crowd module tests.
 * <p>
 * Infrastructure beans (HBase Connection, Neo4j Driver, MongoClient) are
 * annotated with @Profile so they match the corresponding storage profile.
 * Service interface fallbacks use @ConditionalOnMissingBean so real
 * implementations (when activated via @Profile) take precedence.
 */
@TestConfiguration
public class CrowdTestInfraConfig {

    // ==================== Infrastructure Mocks ====================

    @Bean
    @Profile("hbase")
    public Connection hbaseConnection() {
        Connection mockConn = Mockito.mock(Connection.class);
        Table mockTable = Mockito.mock(Table.class);
        ResultScanner mockScanner = Mockito.mock(ResultScanner.class);

        try {
            Mockito.when(mockConn.getTable(any(TableName.class))).thenReturn(mockTable);
            Mockito.when(mockTable.getScanner(any(Scan.class))).thenReturn(mockScanner);
        } catch (Exception e) {
            throw new RuntimeException("Failed to setup HBase mock", e);
        }

        Iterator<Result> emptyIter = Collections.emptyIterator();
        Mockito.when(mockScanner.iterator()).thenReturn(emptyIter);

        return mockConn;
    }

    @Bean
    @Profile("neo4j")
    public Driver neo4jDriver() {
        return Mockito.mock(Driver.class);
    }

    @Bean
    @Profile("mongo")
    public MongoClient mongoClient() {
        MongoClient client = Mockito.mock(MongoClient.class);
        MongoDatabase db = Mockito.mock(MongoDatabase.class);
        MongoCollection col = Mockito.mock(MongoCollection.class);
        Mockito.when(client.getDatabase(anyString())).thenReturn(db);
        Mockito.when(db.getCollection(anyString())).thenReturn(col);
        return client;
    }

    // ==================== Service interface fallbacks ====================
    // These ensure controllers can be wired even when a @Profile'd
    // implementation is not active for the current test.

    @Bean
    @ConditionalOnMissingBean(CrowdQueryService.class)
    public CrowdQueryService crowdQueryService() {
        return Mockito.mock(CrowdQueryService.class);
    }

    @Bean
    @ConditionalOnMissingBean(GraphQueryService.class)
    public GraphQueryService graphQueryService() {
        return Mockito.mock(GraphQueryService.class);
    }

    @Bean
    @ConditionalOnMissingBean(AdCreativeReadService.class)
    public AdCreativeReadService adCreativeReadService() {
        return Mockito.mock(AdCreativeReadService.class);
    }

    // ==================== Redis Mock ====================

    @Bean
    public RedisConnectionFactory redisConnectionFactory() {
        return Mockito.mock(RedisConnectionFactory.class);
    }

    @Bean
    public StringRedisTemplate stringRedisTemplate() {
        return Mockito.mock(StringRedisTemplate.class);
    }
}
