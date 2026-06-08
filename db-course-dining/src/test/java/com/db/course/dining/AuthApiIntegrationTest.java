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

import java.util.Map;

import static org.hamcrest.Matchers.*;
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
}
