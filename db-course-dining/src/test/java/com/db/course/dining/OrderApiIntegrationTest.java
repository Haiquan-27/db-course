package com.db.course.dining;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.ServletException;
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
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Order API endpoints.
 * Uses ordered test methods to maintain a coherent order flow.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@ActiveProfiles("test")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OrderApiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private RedisConnectionFactory redisConnectionFactory;

    @MockBean
    private StringRedisTemplate stringRedisTemplate;

    @Test
    @Order(1)
    void createOrder_returnsOrderIdAndAmount() throws Exception {
        Map<String, Object> orderRequest = Map.of(
                "restaurant_id", "r_001",
                "device_id", "d_test_device",
                "items", List.of(
                        Map.of("dish_id", "dish_001", "quantity", 2),
                        Map.of("dish_id", "dish_005", "quantity", 1)
                )
        );

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(orderRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.order_id").isString())
                .andExpect(jsonPath("$.data.order_id", startsWith("o_")))
                .andExpect(jsonPath("$.data.actual_amount").isNumber())
                .andExpect(jsonPath("$.data.create_time").isString());
    }

    @Test
    @Order(2)
    void createOrder_invalidDish_returnsError() {
        Map<String, Object> orderRequest = Map.of(
                "restaurant_id", "r_001",
                "device_id", "d_test_device",
                "items", List.of(
                        Map.of("dish_id", "dish_nonexistent", "quantity", 1)
                )
        );

        // Service throws IllegalArgumentException which results in ServletException
        assertThatThrownBy(() -> mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(orderRequest))))
                .isInstanceOf(ServletException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Dish not available");
    }

    @Test
    @Order(3)
    void getOrderDetail_withValidId_returnsDetail() throws Exception {
        mockMvc.perform(get("/api/v1/orders/{id}", "o_test_001")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.order_id").value("o_test_001"))
                .andExpect(jsonPath("$.data.status").value("pending"))
                .andExpect(jsonPath("$.data.total_amount").isNumber())
                .andExpect(jsonPath("$.data.items").isArray())
                .andExpect(jsonPath("$.data.items.length()").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data.items[0].dish_id").isString())
                .andExpect(jsonPath("$.data.items[0].dish_name").isString())
                .andExpect(jsonPath("$.data.items[0].quantity").isNumber());
    }

    @Test
    @Order(4)
    void getOrderDetail_withInvalidId_returnsFail() throws Exception {
        mockMvc.perform(get("/api/v1/orders/{id}", "o_nonexistent")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1))
                .andExpect(jsonPath("$.message").value("Order not found"));
    }

    @Test
    @Order(5)
    void getUserOrders_withoutAuth_returnsUnauthorized() throws Exception {
        mockMvc.perform(get("/api/v1/orders/user/current")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isBadRequest());
    }

    @Test
    @Order(6)
    void cancelOrder_withoutAuth_returnsBadRequest() throws Exception {
        mockMvc.perform(put("/api/v1/orders/{id}/cancel", "o_test_001")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isBadRequest());
    }

    @Test
    @Order(7)
    void registerCreateAndCancelOrder_flow() throws Exception {
        // Step 1: Register a new user
        String registerJson = objectMapper.writeValueAsString(Map.of(
                "phone", "13900009999",
                "password", "testPass123",
                "nickname", "OrderTestUser",
                "city", "深圳"
        ));

        var registerResult = mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(registerJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.token").isString())
                .andReturn();

        String responseBody = registerResult.getResponse().getContentAsString();
        String token = objectMapper.readTree(responseBody).path("data").path("token").asText();

        // Step 2: Create an order with the token
        Map<String, Object> orderRequest = Map.of(
                "restaurant_id", "r_001",
                "device_id", "d_test_device_002",
                "items", List.of(
                        Map.of("dish_id", "dish_001", "quantity", 1),
                        Map.of("dish_id", "dish_002", "quantity", 1)
                )
        );

        var orderResult = mockMvc.perform(post("/api/v1/orders")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(orderRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.order_id", startsWith("o_")))
                .andReturn();

        String orderResponse = orderResult.getResponse().getContentAsString();
        String orderId = objectMapper.readTree(orderResponse).path("data").path("order_id").asText();

        // Step 3: Get user orders (should include the new order)
        mockMvc.perform(get("/api/v1/orders/user/current")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.list").isArray())
                .andExpect(jsonPath("$.data.list.length()").value(greaterThanOrEqualTo(1)));

        // Step 4: Cancel the order
        mockMvc.perform(put("/api/v1/orders/{id}/cancel", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.status").value("cancelled"));

        // Step 5: Verify order status changed
        mockMvc.perform(get("/api/v1/orders/{id}", orderId)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.status").value("cancelled"));
    }

    @Test
    @Order(8)
    void payOrder_success_returnsPaidStatus() throws Exception {
        String token = registerTestUser("13900008888", "PayTestUser");
        String orderId = createTestOrder(token);

        mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.status").value("paid"))
                .andExpect(jsonPath("$.data.orderId").value(orderId))
                .andExpect(jsonPath("$.data.payTime").isString());
    }

    @Test
    @Order(9)
    void payOrder_invalidPayMethod_returnsError() throws Exception {
        String token = registerTestUser("13900008889", "PayInvalidUser");
        String orderId = createTestOrder(token);

        mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "credit_card"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1));
    }

    @Test
    @Order(10)
    void payOrder_alreadyPaid_returnsError() throws Exception {
        String token = registerTestUser("13900008890", "PayTwiceUser");
        String orderId = createTestOrder(token);

        // Pay once
        mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "wechat"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("paid"));

        // Try to pay again
        mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1));
    }

    @Test
    @Order(11)
    void advanceStatus_paidToCooking_success() throws Exception {
        String token = registerTestUser("13900008891", "AdvanceUser");
        String orderId = createTestOrder(token);

        // Pay first
        mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
                .andExpect(status().isOk());

        // Advance to cooking
        mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("status", "cooking"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("cooking"));

        // Advance to delivering
        mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("status", "delivering"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("delivering"));

        // Advance to completed
        mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("status", "completed"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("completed"));
    }

    @Test
    @Order(12)
    void advanceStatus_invalidTransition_returnsError() throws Exception {
        String token = registerTestUser("13900008892", "InvalidAdvanceUser");
        String orderId = createTestOrder(token);

        // Try to skip to completed from pending (should fail)
        mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("status", "completed"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1));
    }

    @Test
    @Order(13)
    void refundOrder_paid_success() throws Exception {
        String token = registerTestUser("13900008893", "RefundUser");
        String orderId = createTestOrder(token);

        // Pay first
        mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
                .andExpect(status().isOk());

        // Refund
        mockMvc.perform(post("/api/v1/orders/{id}/refund", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("reason", "不想吃了"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.status").value("refunded"));
    }

    @Test
    @Order(14)
    void refundOrder_pending_returnsError() throws Exception {
        String token = registerTestUser("13900008894", "RefundPendingUser");
        String orderId = createTestOrder(token);

        // Try to refund a pending order (should fail)
        mockMvc.perform(post("/api/v1/orders/{id}/refund", orderId)
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of("reason", "test"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1));
    }

    // Helper methods
    private String registerTestUser(String phone, String nickname) throws Exception {
        String registerJson = objectMapper.writeValueAsString(Map.of(
                "phone", phone,
                "password", "testPass123",
                "nickname", nickname,
                "city", "深圳"
        ));
        var result = mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(registerJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andReturn();
        String responseBody = result.getResponse().getContentAsString();
        return objectMapper.readTree(responseBody).path("data").path("token").asText();
    }

    private String createTestOrder(String token) throws Exception {
        Map<String, Object> orderRequest = Map.of(
                "restaurant_id", "r_001",
                "device_id", "d_test_device_pay",
                "items", List.of(
                        Map.of("dish_id", "dish_001", "quantity", 1)
                )
        );
        var result = mockMvc.perform(post("/api/v1/orders")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(orderRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andReturn();
        String responseBody = result.getResponse().getContentAsString();
        return objectMapper.readTree(responseBody).path("data").path("order_id").asText();
    }
}
