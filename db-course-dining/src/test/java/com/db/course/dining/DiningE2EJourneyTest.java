package com.db.course.dining;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * End-to-end user journey: register → login → browse → order → pay → advance → refund.
 * Verifies the full dining API data flow against H2 in-memory DB.
 *
 * Mocks RestaurantService to skip crowd-api/recommendation dependencies, and
 * mocks Redis beans (same pattern as the other dining integration tests).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@ActiveProfiles("test")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DiningE2EJourneyTest {

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private JdbcTemplate jdbc;

    @MockBean private com.db.course.dining.service.RestaurantService restaurantService;
    @MockBean private RedisConnectionFactory redisConnectionFactory;
    @MockBean private StringRedisTemplate stringRedisTemplate;

    private static String token;
    private static String userId;
    private static String orderId;

    @Test
    @Order(1)
    void step1_register() throws Exception {
        Map<String, Object> body = Map.of(
                "phone", "13900001111",
                "password", "Pass1234",
                "nickname", "E2EUser",
                "city", "上海"
        );
        MvcResult mr = mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(body)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.token").isNotEmpty())
                .andExpect(jsonPath("$.data.user_id", org.hamcrest.Matchers.startsWith("u_")))
                .andReturn();
        Map<String, Object> resp = objectMapper.readValue(mr.getResponse().getContentAsString(), Map.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> data = (Map<String, Object>) resp.get("data");
        token = (String) data.get("token");
        userId = (String) data.get("user_id");

        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM t_user WHERE user_id = ?",
                Integer.class, userId);
        assert count != null && count == 1 : "user not persisted";
    }

    @Test
    @Order(2)
    void step2_login() throws Exception {
        Map<String, Object> body = Map.of(
                "phone", "13900001111",
                "password", "Pass1234"
        );
        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(body)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.token").isNotEmpty());
    }

    @Test
    @Order(3)
    void step3_get_recommendations() throws Exception {
        when(restaurantService.getRecommendations(eq(userId), anyString(), anyString(), anyInt()))
                .thenReturn(List.of());

        mockMvc.perform(get("/api/v1/restaurants/recommendations")
                        .param("userId", userId)
                        .param("city", "上海")
                        .param("mealTime", "lunch")
                        .param("limit", "10")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));
    }

    @Test
    @Order(4)
    void step4_create_order() throws Exception {
        Map<String, Object> body = Map.of(
                "restaurant_id", "r_001",
                "device_id", "d_e2e_device",
                "items", List.of(
                        Map.of("dish_id", "dish_001", "quantity", 2)
                )
        );
        MvcResult mr = mockMvc.perform(post("/api/v1/orders")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(body)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.order_id", org.hamcrest.Matchers.startsWith("o_")))
                .andReturn();
        Map<String, Object> resp = objectMapper.readValue(mr.getResponse().getContentAsString(), Map.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> data = (Map<String, Object>) resp.get("data");
        orderId = (String) data.get("order_id");

        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, orderId);
        assert "pending".equals(status) : "order not in pending state, got: " + status;
    }

    @Test
    @Order(5)
    void step5_pay_order() throws Exception {
        mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));

        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, orderId);
        assert "paid".equals(status) : "order not in paid state after payOrder, got: " + status;

        java.time.LocalDateTime payTime = jdbc.queryForObject(
                "SELECT pay_time FROM t_order WHERE order_id = ?",
                java.time.LocalDateTime.class, orderId);
        assert payTime != null : "pay_time was not set";
    }

    @Test
    @Order(6)
    void step6_advance_status() throws Exception {
        for (String next : new String[]{"cooking", "delivering", "completed"}) {
            mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of("status", next))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value(0));
        }
        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, orderId);
        assert "completed".equals(status) : "order not in completed state, got: " + status;
    }

    @Test
    @Order(7)
    void step7_refund() throws Exception {
        // Note: refundOrder requires status in {paid, cooking, delivering}. After step 6 the
        // order is "completed" which is NOT refundable. Insert a fresh order, pay it, then refund.
        // (This keeps the test self-contained and avoids state-machine conflicts.)
        Map<String, Object> body = Map.of(
                "restaurant_id", "r_001",
                "device_id", "d_e2e_device_refund",
                "items", List.of(
                        Map.of("dish_id", "dish_002", "quantity", 1)
                )
        );
        MvcResult mr = mockMvc.perform(post("/api/v1/orders")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(body)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andReturn();
        Map<String, Object> resp = objectMapper.readValue(mr.getResponse().getContentAsString(), Map.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> data = (Map<String, Object>) resp.get("data");
        String refundOrderId = (String) data.get("order_id");

        // Pay it
        mockMvc.perform(post("/api/v1/orders/{id}/pay", refundOrderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "wechat"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));

        // Refund it
        mockMvc.perform(post("/api/v1/orders/{id}/refund", refundOrderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("reason", "test refund"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));

        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, refundOrderId);
        assert "refunded".equals(status) : "order not in refunded state, got: " + status;
    }
}
