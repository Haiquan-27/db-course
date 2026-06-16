package com.db.course.crowd.testcontainers;

import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.crowd.service.BenchmarkStressService;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies the new stress endpoint against real MySQL backend.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"mysql", "test"})
class BenchmarkStressTCTest {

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
    private BenchmarkStressService stressService;

    @Test
    void shouldRejectUnknownBackend() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("nonsense").iterations(10).crowdId("x").build();
        assertThatThrownBy(() -> stressService.run(req))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown backend");
    }

    @Test
    void shouldRunCrowdMysqlStress() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-mysql")
                .iterations(20)
                .crowdId("crowd_test_001")
                .build();
        BenchmarkStressResult result = stressService.run(req);
        assertThat(result.getBackend()).isEqualTo("crowd-mysql");
        assertThat(result.getIterations()).isEqualTo(20);
        assertThat(result.getP50()).isGreaterThanOrEqualTo(0.0);
        int histSum = result.getHistogram().values().stream().mapToInt(Integer::intValue).sum();
        assertThat(histSum).isEqualTo(20 - result.getErrors());
    }
}
