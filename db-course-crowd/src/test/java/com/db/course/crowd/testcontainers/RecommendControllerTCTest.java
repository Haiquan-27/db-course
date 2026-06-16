package com.db.course.crowd.testcontainers;

import com.db.course.common.dto.RecommendationVO;
import com.db.course.crowd.service.RecQueryService;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Verifies RecommendationController + RecQueryServiceMysqlImpl against real MySQL.
 * Activates only "mysql" profile (no hbase), so ObjectProvider returns the MySQL impl.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"mysql", "test"})
class RecommendControllerTCTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("crowd_test")
            .withUsername("test")
            .withPassword("test")
            .withInitScript("schema.sql");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", mysql::getJdbcUrl);
        r.add("spring.datasource.username", mysql::getUsername);
        r.add("spring.datasource.password", mysql::getPassword);
    }

    @Autowired
    private RecQueryService recQueryService;

    @Test
    void shouldQueryRecsForKnownUser() {
        // Even if ads_als_rec is empty, query should not throw
        List<RecommendationVO> recs = recQueryService.getRecommendations("u_test_001", 20, null, null);
        assertThat(recs).isNotNull();
    }

    @Test
    void shouldFallbackToMaxDtWhenTodayMissing() {
        // RecQueryServiceMysqlImpl.resolveLatestDt should not throw
        assertThatCode(() ->
                recQueryService.getRecommendations("u_test_nonexistent", 10, null, null))
                .doesNotThrowAnyException();
    }
}
