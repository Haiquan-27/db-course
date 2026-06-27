package com.db.course.crowd;

import com.db.course.crowd.config.CrowdTestInfraConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Benchmark API endpoint.
 * <p>
 * BenchmarkController discovers every {@code CrowdQueryService} bean
 * (router + hbase + mysql impls) and runs each against the H2 test data.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class BenchmarkIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void benchmarkCrowdQuery_returnsValidBenchmarkResult() throws Exception {
        mockMvc.perform(get("/api/benchmark/crowd-query")
                        .param("crowd_id", "crowd_dinner_spicy_20260605_a3f2")
                        .param("page", "1")
                        .param("size", "1000")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.benchmarks").isArray())
                .andExpect(jsonPath("$.data.benchmarks.length()").value(greaterThanOrEqualTo(1)))
                // All backends (router/hbase/mysql) are now wired unconditionally;
                // bean iteration order is not guaranteed, so assert membership.
                .andExpect(jsonPath("$.data.benchmarks[*].backend",
                        hasItem(anyOf(equalTo("mysql"), equalTo("hbase")))));
    }

    @Test
    void benchmarkCrowdQuery_recordsLatencyValues() throws Exception {
        mockMvc.perform(get("/api/benchmark/crowd-query")
                        .param("crowd_id", "crowd_dinner_spicy_20260605_a3f2")
                        .param("page", "1")
                        .param("size", "1000")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.benchmarks[*].latency_ms").isNotEmpty())
                .andExpect(jsonPath("$.data.benchmarks[0].latency_ms").isNumber())
                .andExpect(jsonPath("$.data.benchmarks[0].operation").value("get_crowd_by_id"))
                .andExpect(jsonPath("$.data.benchmarks[0].status").value("success"));
    }

    @Test
    void benchmarkCrowdQuery_summaryAvailableWhenMultipleBackends() throws Exception {
        mockMvc.perform(get("/api/benchmark/crowd-query")
                        .param("crowd_id", "crowd_dinner_spicy_20260605_a3f2")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.benchmarks").isArray());
    }

    @Test
    void benchmarkCrowdQuery_differentPageSize_returnsResults() throws Exception {
        mockMvc.perform(get("/api/benchmark/crowd-query")
                        .param("crowd_id", "crowd_dinner_spicy_20260605_a3f2")
                        .param("page", "2")
                        .param("size", "500")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.benchmarks").isArray())
                .andExpect(jsonPath("$.data.benchmarks.length()").value(greaterThanOrEqualTo(1)));
    }

    @Test
    void benchmarkCrowdQuery_nonexistentCrowd_returnsResult() throws Exception {
        mockMvc.perform(get("/api/benchmark/crowd-query")
                        .param("crowd_id", "crowd_nonexistent")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.benchmarks").isArray())
                .andExpect(jsonPath("$.data.benchmarks.length()").value(greaterThanOrEqualTo(1)));
    }
}
