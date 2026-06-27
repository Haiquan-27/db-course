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
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.Collections;
import java.util.Iterator;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Test infrastructure configuration providing mock beans for external
 * storage backends (HBase, Neo4j, MongoDB, Redis) used by crowd module tests.
 * <p>
 * Since Task 6 removed {@code @Profile} from the storage Config classes, the
 * single test Spring context wires ALL four stores unconditionally. This class
 * overrides every storage-client bean with Mockito mocks so {@code @SpringBootTest}
 * runs green WITHOUT real HBase / Neo4j / Mongo / Redis infrastructure.
 * <p>
 * {@code spring.main.allow-bean-definition-overriding=true} (set in
 * {@code application-test.yml}) lets these mocks replace the real
 * {@code @Configuration}-produced beans.
 */
@TestConfiguration
public class CrowdTestInfraConfig {

    // ==================== Infrastructure Mocks ====================
    // Unconditional — single test context wires every store.

    @Bean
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
    public Driver neo4jDriver() {
        return Mockito.mock(Driver.class);
    }

    @Bean
    public MongoClient mongoClient() {
        MongoClient client = Mockito.mock(MongoClient.class);
        MongoDatabase db = Mockito.mock(MongoDatabase.class);
        MongoCollection<?> col = Mockito.mock(MongoCollection.class);
        Mockito.when(client.getDatabase(anyString())).thenReturn(db);
        // doReturn bypasses Mockito's generic type inference for MongoCollection<T>.
        Mockito.doReturn(col).when(db).getCollection(anyString());
        return client;
    }

    @Bean
    public MongoDatabase mongoDatabase(MongoClient mongoClient) {
        return Mockito.mock(MongoDatabase.class);
    }

    // ==================== Service interface fallbacks ====================
    // Routers (@Primary) normally satisfy these interfaces; the fallbacks
    // remain as a safety net in case a sliced test bypasses component-scan.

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
    // StringRedisTemplate#opsForValue() must return a non-null ValueOperations,
    // otherwise CrowdCacheService throws NPE during request handling.

    @Bean
    public RedisConnectionFactory redisConnectionFactory() {
        return Mockito.mock(RedisConnectionFactory.class);
    }

    @Bean
    public StringRedisTemplate stringRedisTemplate(RedisConnectionFactory cf) {
        StringRedisTemplate template = Mockito.mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ValueOperations<String, String> valueOps = Mockito.mock(ValueOperations.class);
        Mockito.when(template.opsForValue()).thenReturn(valueOps);
        return template;
    }
}
