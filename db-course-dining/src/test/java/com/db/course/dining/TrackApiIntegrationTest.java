package com.db.course.dining;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Track Event API endpoints.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@ActiveProfiles("test")
class TrackApiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private RedisConnectionFactory redisConnectionFactory;

    @MockBean
    private StringRedisTemplate stringRedisTemplate;

    @Test
    void receiveSingleEvent_returnsEventId() throws Exception {
        Map<String, Object> event = Map.of(
                "device_id", "d_test_device_001",
                "event_type", "page_view",
                "page_url", "/restaurant/list",
                "city", "北京"
        );

        mockMvc.perform(post("/api/v1/track/event")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(event)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.event_id").isString())
                .andExpect(jsonPath("$.data.event_id", startsWith("e_")));
    }

    @Test
    void receiveSingleEvent_withFullPayload_returnsEventId() throws Exception {
        Map<String, Object> event = new HashMap<>();
        event.put("device_id", "d_A3F2B9C01D04");
        event.put("user_id", "u_B4E3A1D02C05");
        event.put("event_type", "click");
        event.put("page_url", "/restaurant/detail?id=r_001");
        event.put("element_id", "coupon_btn");
        event.put("restaurant_id", "r_001");
        event.put("duration_ms", 45000);
        event.put("city", "上海");
        event.put("district", "浦东新区");
        event.put("device_type", "mobile");
        event.put("os_type", "ios");
        event.put("extra_data", "{\"source\":\"ad_banner\"}");

        mockMvc.perform(post("/api/v1/track/event")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(event)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.event_id", startsWith("e_")));
    }

    @Test
    void receiveBatch_returnsListOfEventIds() throws Exception {
        List<Map<String, Object>> batch = List.of(
                Map.of("device_id", "d_batch_001", "event_type", "page_view"),
                Map.of("device_id", "d_batch_001", "event_type", "click")
        );

        mockMvc.perform(post("/api/v1/track/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batch)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").isArray())
                .andExpect(jsonPath("$.data.length()").value(2))
                .andExpect(jsonPath("$.data[0]", startsWith("e_")));
    }

    @Test
    void getDeviceId_returnsValidSnowflakeId() throws Exception {
        mockMvc.perform(get("/api/v1/track/device-id")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.device_id").isString())
                .andExpect(jsonPath("$.data.device_id", startsWith("d_")));
    }

    @Test
    void rejectMissingDeviceId_with400() throws Exception {
        Map<String, Object> invalidEvent = Map.of(
                "event_type", "page_view"
        );

        mockMvc.perform(post("/api/v1/track/event")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalidEvent)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectMissingEventType_with400() throws Exception {
        Map<String, Object> invalidEvent = Map.of(
                "device_id", "d_test_001"
        );

        mockMvc.perform(post("/api/v1/track/event")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalidEvent)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectEmptyRequestBody_with400() throws Exception {
        mockMvc.perform(post("/api/v1/track/event")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest());
    }
}
