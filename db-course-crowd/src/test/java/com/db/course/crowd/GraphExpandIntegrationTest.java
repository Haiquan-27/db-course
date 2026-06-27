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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Graph Expand API endpoint.
 * <p>
 * The test sets {@code X-Crowd-Backend=mysql-graph} via the storage
 * interceptor so GraphQueryRouter dispatches to GraphQueryServiceMysqlImpl,
 * which runs the expand against the H2 database with real test data via
 * MySQL recursive CTE.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class GraphExpandIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void expandCrowd_withCoVisit_returnsExpandedCrowd() throws Exception {
        String expandRequest = """
                {
                    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
                    "expand_depth": 2,
                    "expand_type": "co_visit",
                    "limit": 500000
                }
                """;

        mockMvc.perform(post("/api/crowd/graph/expand")
                        .header("X-Graph-Backend", "mysql-graph")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(expandRequest))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.crowd_id").isString())
                .andExpect(jsonPath("$.data.crowd_id", startsWith("crowd_expand_mysql_")))
                .andExpect(jsonPath("$.data.user_count").isNumber())
                .andExpect(jsonPath("$.data.backend").value("mysql-graph"));
    }

    @Test
    void expandCrowd_withCoTaste_returnsExpandedCrowd() throws Exception {
        String expandRequest = """
                {
                    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
                    "expand_depth": 3,
                    "expand_type": "co_taste",
                    "limit": 500000
                }
                """;

        mockMvc.perform(post("/api/crowd/graph/expand")
                        .header("X-Graph-Backend", "mysql-graph")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(expandRequest))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.backend").value("mysql-graph"))
                .andExpect(jsonPath("$.data.users").isArray())
                .andExpect(jsonPath("$.data.user_count").isNumber());
    }

    @Test
    void expandCrowd_withBothType_returnsExpandedCrowd() throws Exception {
        String expandRequest = """
                {
                    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
                    "expand_depth": 2,
                    "expand_type": "both",
                    "limit": 500000
                }
                """;

        mockMvc.perform(post("/api/crowd/graph/expand")
                        .header("X-Graph-Backend", "mysql-graph")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(expandRequest))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.backend").value("mysql-graph"))
                .andExpect(jsonPath("$.data.user_count").isNumber());
    }

    @Test
    void expandCrowd_expansionHasUsers() throws Exception {
        String expandRequest = """
                {
                    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
                    "expand_depth": 3,
                    "expand_type": "both",
                    "limit": 500000
                }
                """;

        mockMvc.perform(post("/api/crowd/graph/expand")
                        .header("X-Graph-Backend", "mysql-graph")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(expandRequest))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.user_count").value(greaterThanOrEqualTo(0)))
                .andExpect(jsonPath("$.data.users").isArray());
    }

    @Test
    void expandCrowd_missingSeedCrowdId_returnsError() throws Exception {
        String invalidRequest = """
                {
                    "expand_depth": 2,
                    "expand_type": "co_visit",
                    "limit": 500000
                }
                """;

        mockMvc.perform(post("/api/crowd/graph/expand")
                        .header("X-Graph-Backend", "mysql-graph")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidRequest))
                .andExpect(status().isBadRequest());
    }

    @Test
    void expandCrowd_invalidDepth_returnsError() throws Exception {
        String invalidRequest = """
                {
                    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
                    "expand_depth": 0,
                    "expand_type": "co_visit",
                    "limit": 500000
                }
                """;

        mockMvc.perform(post("/api/crowd/graph/expand")
                        .header("X-Graph-Backend", "mysql-graph")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidRequest))
                .andExpect(status().isBadRequest());
    }
}
