package com.db.course.dining;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Auth API endpoints (register and login).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@ActiveProfiles("test")
class AuthApiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private RedisConnectionFactory redisConnectionFactory;

    @MockBean
    private StringRedisTemplate stringRedisTemplate;

    @Test
    void registerNewUser_returnsTokenAndUserId() throws Exception {
        Map<String, String> registerRequest = Map.of(
                "phone", "13900001111",
                "password", "testPass123",
                "nickname", "新用户测试",
                "city", "北京"
        );

        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(registerRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.user_id").isString())
                .andExpect(jsonPath("$.data.user_id", startsWith("u_")))
                .andExpect(jsonPath("$.data.token").isString())
                .andExpect(jsonPath("$.data.nickname").value("新用户测试"));
    }

    @Test
    void login_withCorrectCredentials_returnsToken() throws Exception {
        // First register a user
        String phone = "13900002222";
        String password = "correctPass123";
        String nickname = "LoginTestUser";

        Map<String, String> registerRequest = Map.of(
                "phone", phone,
                "password", password,
                "nickname", nickname
        );

        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(registerRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));

        // Then login with the same credentials
        Map<String, String> loginRequest = Map.of(
                "phone", phone,
                "password", password
        );

        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(loginRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.user_id").isString())
                .andExpect(jsonPath("$.data.user_id", startsWith("u_")))
                .andExpect(jsonPath("$.data.token").isString())
                .andExpect(jsonPath("$.data.nickname").value("LoginTestUser"));
    }

    @Test
    void login_withWrongPassword_returnsError() throws Exception {
        // Register a user first
        String phone = "13900003333";
        String password = "realPassword";

        Map<String, String> registerRequest = Map.of(
                "phone", phone,
                "password", password,
                "nickname", "WrongPassTest"
        );

        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(registerRequest)))
                .andExpect(status().isOk());

        // Try login with wrong password
        Map<String, String> loginRequest = Map.of(
                "phone", phone,
                "password", "wrongPassword"
        );

        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(loginRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1))
                .andExpect(jsonPath("$.message").value(containsString("Invalid password")));
    }

    @Test
    void login_withNonExistentPhone_returnsError() throws Exception {
        Map<String, String> loginRequest = Map.of(
                "phone", "19900000000",
                "password", "somePassword"
        );

        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(loginRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1))
                .andExpect(jsonPath("$.message").value(containsString("User not found")));
    }

    @Test
    void register_duplicatePhone_returnsError() throws Exception {
        // The existing user from data.sql has phone 13800138001
        Map<String, String> registerRequest = Map.of(
                "phone", "13800138001",
                "password", "somePass",
                "nickname", "DuplicateUser"
        );

        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(registerRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1))
                .andExpect(jsonPath("$.message").value(containsString("already registered")));
    }

    @Test
    void register_withDeviceId_linksMapping() throws Exception {
        Map<String, String> registerRequest = Map.of(
                "phone", "13900004444",
                "password", "testPass123",
                "nickname", "DeviceLinkUser"
        );

        mockMvc.perform(post("/api/v1/auth/register")
                        .header("X-Device-Id", "d_test_link_device")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(registerRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.user_id").isString());
    }

    @Test
    void register_missingRequiredFields_returns400() throws Exception {
        // Missing password
        Map<String, String> invalidRequest = Map.of(
                "phone", "13900005555",
                "nickname", "NoPassword"
        );

        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalidRequest)))
                .andExpect(status().isBadRequest());
    }

    /**
     * Regression test for the "Unauthorized after pod restart" bug: a token issued while Redis
     * was briefly unreachable lands only in the in-memory fallback. Once Redis recovers, the next
     * authenticated request must self-heal by promoting that token back to Redis, so it survives
     * pod restarts and works across pods — instead of silently disappearing (Unauthorized).
     */
    @Test
    void tokenIssuedWhileRedisDown_selfHealsToRedisOnNextRequest() throws Exception {
        // Phase 1 — Redis down: SET throws, so the token is stored only in the in-memory fallback.
        @SuppressWarnings("unchecked")
        ValueOperations<String, String> downOps = mock(ValueOperations.class);
        doThrow(new RuntimeException("redis down"))
                .when(downOps).set(anyString(), anyString(), anyLong(), eq(TimeUnit.SECONDS));
        when(stringRedisTemplate.opsForValue()).thenReturn(downOps);

        Map<String, String> registerRequest = Map.of(
                "phone", "13900006666",
                "password", "testPass123",
                "nickname", "SelfHealUser"
        );
        String body = mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(registerRequest)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andReturn().getResponse().getContentAsString();
        String token = objectMapper.readTree(body).at("/data/token").asText();
        String userId = objectMapper.readTree(body).at("/data/user_id").asText();
        assertFalse(token.isBlank(), "register should return a token even when Redis is down");

        // Phase 2 — Redis recovers: GET misses (key absent), SET succeeds.
        @SuppressWarnings("unchecked")
        ValueOperations<String, String> upOps = mock(ValueOperations.class);
        when(upOps.get("db-course:token:" + token)).thenReturn(null);
        when(stringRedisTemplate.opsForValue()).thenReturn(upOps);

        // Any authenticated endpoint resolves the user via validateToken. With the self-heal,
        // the fallback token is accepted AND promoted to Redis, so the call succeeds instead of
        // returning {code:-1, message:"Unauthorized"}.
        mockMvc.perform(get("/api/v1/users/me")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.user_id").value(userId));

        // The discriminating assertion: validateToken must have written the token back to Redis.
        verify(upOps).set(eq("db-course:token:" + token), eq(userId), anyLong(), eq(TimeUnit.SECONDS));
    }
}
