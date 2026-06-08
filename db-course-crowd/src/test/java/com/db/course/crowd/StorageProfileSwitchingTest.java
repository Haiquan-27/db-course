package com.db.course.crowd;

import com.db.course.crowd.config.CrowdTestInfraConfig;
import com.db.course.crowd.service.AdCreativeReadService;
import com.db.course.crowd.service.CrowdQueryService;
import com.db.course.crowd.service.GraphQueryService;
import com.db.course.crowd.service.hbase.CrowdQueryServiceHBaseImpl;
import com.db.course.crowd.service.mongo.AdCreativeReadServiceMongoImpl;
import com.db.course.crowd.service.mysql.AdCreativeReadServiceMysqlImpl;
import com.db.course.crowd.service.mysql.CrowdQueryServiceMysqlImpl;
import com.db.course.crowd.service.mysql.GraphQueryServiceMysqlImpl;
import com.db.course.crowd.service.neo4j.GraphQueryServiceNeo4jImpl;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CRITICAL TEST: Verifies that @Profile-based storage backend switching works
 * correctly. Each test class activates a specific profile and asserts
 * that the correct implementation bean is created by the Spring container.
 * <p>
 * Tests all 6 implementation pairs:
 * <ul>
 *   <li>hbase → CrowdQueryServiceHBaseImpl</li>
 *   <li>mysql → CrowdQueryServiceMysqlImpl</li>
 *   <li>neo4j → GraphQueryServiceNeo4jImpl</li>
 *   <li>mysql-graph → GraphQueryServiceMysqlImpl</li>
 *   <li>mongo → AdCreativeReadServiceMongoImpl</li>
 *   <li>mysql-json → AdCreativeReadServiceMysqlImpl</li>
 * </ul>
 */

@SpringBootTest(classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@ActiveProfiles({"hbase", "test"})
class HbaseCrowdQueryTest {

    @Autowired
    private CrowdQueryService crowdQueryService;

    @Test
    void hbaseProfile_shouldCreateHBaseImpl() {
        assertThat(crowdQueryService)
                .as("CrowdQueryService bean with profile 'hbase' should be CrowdQueryServiceHBaseImpl")
                .isExactlyInstanceOf(CrowdQueryServiceHBaseImpl.class);
    }
}

@SpringBootTest(classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@ActiveProfiles({"mysql", "test"})
class MysqlCrowdQueryTest {

    @Autowired
    private CrowdQueryService crowdQueryService;

    @Test
    void mysqlProfile_shouldCreateMysqlImpl() {
        assertThat(crowdQueryService)
                .as("CrowdQueryService bean with profile 'mysql' should be CrowdQueryServiceMysqlImpl")
                .isExactlyInstanceOf(CrowdQueryServiceMysqlImpl.class);
    }
}

@SpringBootTest(classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@ActiveProfiles({"neo4j", "test"})
class Neo4jGraphQueryTest {

    @Autowired
    private GraphQueryService graphQueryService;

    @Test
    void neo4jProfile_shouldCreateNeo4jImpl() {
        assertThat(graphQueryService)
                .as("GraphQueryService bean with profile 'neo4j' should be GraphQueryServiceNeo4jImpl")
                .isExactlyInstanceOf(GraphQueryServiceNeo4jImpl.class);
    }
}

@SpringBootTest(classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@ActiveProfiles({"mysql-graph", "test"})
class MysqlGraphQueryTest {

    @Autowired
    private GraphQueryService graphQueryService;

    @Test
    void mysqlGraphProfile_shouldCreateMysqlGraphImpl() {
        assertThat(graphQueryService)
                .as("GraphQueryService bean with profile 'mysql-graph' should be GraphQueryServiceMysqlImpl")
                .isExactlyInstanceOf(GraphQueryServiceMysqlImpl.class);
    }
}

@SpringBootTest(classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@ActiveProfiles({"mongo", "test"})
class MongoAdCreativeReadTest {

    @Autowired
    private AdCreativeReadService adCreativeReadService;

    @Test
    void mongoProfile_shouldCreateMongoImpl() {
        assertThat(adCreativeReadService)
                .as("AdCreativeReadService bean with profile 'mongo' should be AdCreativeReadServiceMongoImpl")
                .isExactlyInstanceOf(AdCreativeReadServiceMongoImpl.class);
    }
}

@SpringBootTest(classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@ActiveProfiles({"mysql-json", "test"})
class MysqlJsonAdCreativeReadTest {

    @Autowired
    private AdCreativeReadService adCreativeReadService;

    @Test
    void mysqlJsonProfile_shouldCreateMysqlJsonImpl() {
        assertThat(adCreativeReadService)
                .as("AdCreativeReadService bean with profile 'mysql-json' should be AdCreativeReadServiceMysqlImpl")
                .isExactlyInstanceOf(AdCreativeReadServiceMysqlImpl.class);
    }
}
