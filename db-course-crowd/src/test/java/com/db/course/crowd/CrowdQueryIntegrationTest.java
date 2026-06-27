package com.db.course.crowd;

import com.db.course.crowd.config.CrowdTestInfraConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.Map;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Crowd Query API endpoints.
 * <p>
 * The CrowdQueryRouter defaults to the HBase backend, so requests hit the
 * HBase impl (whose HBase {@code Connection} is mocked by CrowdTestInfraConfig).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        classes = {CrowdApplication.class, CrowdTestInfraConfig.class})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class CrowdQueryIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void getCrowdById_returnsUsersArrayWithBackend() throws Exception {
        mockMvc.perform(get("/api/crowd/{crowdId}", "crowd_dinner_spicy_20260605_a3f2")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.crowd_id").value("crowd_dinner_spicy_20260605_a3f2"))
                .andExpect(jsonPath("$.data.backend").value("hbase"))
                .andExpect(jsonPath("$.data.users").isArray())
                .andExpect(jsonPath("$.data.user_count").isNumber());
    }

    @Test
    void getCrowdById_withPagination_returnsExpectedPage() throws Exception {
        mockMvc.perform(get("/api/crowd/{crowdId}", "crowd_dinner_spicy_20260605_a3f2")
                        .param("page", "1")
                        .param("size", "10")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.backend").value("hbase"))
                .andExpect(jsonPath("$.data.users").isArray());
    }

    @Test
    void getCrowdById_withLargePage_exceedsMaxSize() throws Exception {
        mockMvc.perform(get("/api/crowd/{crowdId}", "crowd_dinner_spicy_20260605_a3f2")
                        .param("page", "1")
                        .param("size", "99999")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.backend").value("hbase"));
    }

    @Test
    void exportCrowd_returnsDownloadUrl() throws Exception {
        Map<String, String> exportRequest = Map.of(
                "crowd_id", "crowd_dinner_spicy_20260605_a3f2"
        );

        mockMvc.perform(post("/api/crowd/export")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"crowd_id\":\"crowd_dinner_spicy_20260605_a3f2\",\"format\":\"csv\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.download_url").isString())
                .andExpect(jsonPath("$.data.download_url", containsString("/api/crowd/download/")))
                .andExpect(jsonPath("$.data.backend").value("hbase"))
                .andExpect(jsonPath("$.data.user_count").isNumber());
    }

    @Test
    void exportCrowd_withJsonFormat_returnsDownloadUrl() throws Exception {
        mockMvc.perform(post("/api/crowd/export")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"crowd_id\":\"crowd_dinner_spicy_20260605_a3f2\",\"format\":\"json\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.download_url", containsString(".json")));
    }

    @Test
    void exportCrowd_missingCrowdId_returnsError() throws Exception {
        mockMvc.perform(post("/api/crowd/export")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"format\":\"csv\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1))
                .andExpect(jsonPath("$.message").value("crowd_id is required"));
    }

    @Test
    void getCrowdById_nonExistentId_returnsStructure() throws Exception {
        mockMvc.perform(get("/api/crowd/{crowdId}", "crowd_nonexistent")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.crowd_id").value("crowd_nonexistent"))
                .andExpect(jsonPath("$.data.backend").value("hbase"))
                .andExpect(jsonPath("$.data.users").isArray())
                .andExpect(jsonPath("$.data.user_count").value(0));
    }
}
