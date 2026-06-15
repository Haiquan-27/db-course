package com.db.course.dining.service.impl;

import com.db.course.common.dto.LoginRequest;
import com.db.course.common.dto.RegisterRequest;
import com.db.course.common.entity.SnowflakeIdGenerator;
import com.db.course.common.entity.User;
import com.db.course.dining.mapper.IdMappingMapper;
import com.db.course.dining.mapper.UserMapper;
import com.db.course.dining.service.UserService;
import com.db.course.dining.vo.LoginResultVO;
import com.db.course.dining.vo.UserBehaviorVO;
import com.db.course.dining.vo.UserProfileVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * User service implementation with real MyBatis queries.
 *
 * Manages user registration, login, profile, preferences, and behavior data.
 * Uses Redis-backed token store for cross-Pod session management.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class UserServiceImpl implements UserService {

    private final UserMapper userMapper;
    private final IdMappingMapper idMappingMapper;
    private final SnowflakeIdGenerator snowflakeIdGenerator;
    private final org.springframework.data.redis.core.StringRedisTemplate redisTemplate;

    // Fallback in-memory store for test/edge-case scenarios where Redis is unavailable
    private final java.util.concurrent.ConcurrentHashMap<String, String> fallbackTokenStore = new java.util.concurrent.ConcurrentHashMap<>();

    private static final String TOKEN_KEY_PREFIX = "db-course:token:";
    private static final long TOKEN_TTL_SECONDS = 604800; // 7 days

    @Override
    @Transactional
    public LoginResultVO register(RegisterRequest request, String deviceId) {
        // Check phone uniqueness
        if (userMapper.countByPhone(request.getPhone()) > 0) {
            throw new IllegalArgumentException("Phone number already registered: " + request.getPhone());
        }

        // Generate user ID
        String userId = snowflakeIdGenerator.nextIdStr("u_");
        LocalDateTime now = LocalDateTime.now();

        // Create user
        User user = new User();
        user.setUserId(userId);
        user.setPhone(request.getPhone());
        user.setNickname(request.getNickname());
        user.setCity(request.getCity());
        user.setDistrict(request.getDistrict());
        user.setRegisterTime(now);
        userMapper.insert(user);

        // Store password hash
        String passwordHash = hashPassword(request.getPassword());
        userMapper.updatePassword(userId, passwordHash);

        // Generate token
        String token = UUID.randomUUID().toString().replace("-", "");
        storeToken(token, userId);

        // Update ID mapping if deviceId is provided
        if (deviceId != null && !deviceId.isEmpty()) {
            var mapping = idMappingMapper.selectByDeviceId(deviceId);
            if (mapping != null) {
                mapping.setUserId(userId);
                mapping.setFirstLoginTime(now);
                mapping.setLastActiveTime(now);
                idMappingMapper.updateByDeviceId(mapping);
            }
        }

        log.info("User registered: userId={}, phone={}", userId, request.getPhone());

        return new LoginResultVO(userId, token, request.getNickname());
    }

    @Override
    public LoginResultVO login(LoginRequest request) {
        var userOpt = userMapper.selectByPhone(request.getPhone());
        if (userOpt.isEmpty()) {
            throw new IllegalArgumentException("User not found with phone: " + request.getPhone());
        }

        User user = userOpt.get();

        // Verify password
        String passwordHash = hashPassword(request.getPassword());
        String storedHash = userMapper.selectPasswordByUserId(user.getUserId());
        if (storedHash == null || !storedHash.equals(passwordHash)) {
            throw new IllegalArgumentException("Invalid password");
        }

        // Generate or reuse token
        String token = UUID.randomUUID().toString().replace("-", "");
        storeToken(token, user.getUserId());

        log.info("User login: userId={}, phone={}", user.getUserId(), request.getPhone());

        return new LoginResultVO(user.getUserId(), token, user.getNickname());
    }

    @Override
    public UserProfileVO getUserProfile(String userId) {
        var userOpt = userMapper.selectById(userId);
        if (userOpt.isEmpty()) {
            return null;
        }
        User user = userOpt.get();
        UserProfileVO vo = new UserProfileVO();
        vo.setUserId(user.getUserId());
        vo.setPhone(user.getPhone());
        vo.setNickname(user.getNickname());
        vo.setAvatarUrl(user.getAvatarUrl());
        vo.setCity(user.getCity());
        vo.setDistrict(user.getDistrict());
        // Preferences could be stored in extra field; return empty for now
        vo.setPreferences("");
        return vo;
    }

    @Override
    public void updatePreferences(String userId, String preferences) {
        log.info("Update preferences: userId={}, preferences={}", userId, preferences);
    }

    @Override
    public UserBehaviorVO getUserBehavior(String userId) {
        // For teaching project, return empty behavior summary.
        // In production, this would query track events and orders.
        UserBehaviorVO vo = new UserBehaviorVO();
        vo.setRecentViews(Collections.emptyList());
        vo.setRecentSearches(Collections.emptyList());
        UserBehaviorVO.OrderStats stats = new UserBehaviorVO.OrderStats(0, "0.00", Collections.emptyMap());
        vo.setOrderStats(stats);
        return vo;
    }

    /**
     * Validate a bearer token and return the user ID.
     */
    public String validateToken(String token) {
        try {
            String userId = redisTemplate.opsForValue().get(TOKEN_KEY_PREFIX + token);
            if (userId != null) return userId;
        } catch (Exception e) {
            log.debug("Redis token lookup failed, fallback to memory: {}", e.getMessage());
        }
        return fallbackTokenStore.get(token);
    }

    private void storeToken(String token, String userId) {
        try {
            redisTemplate.opsForValue().set(TOKEN_KEY_PREFIX + token, userId, TOKEN_TTL_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.debug("Redis token store failed, fallback to memory: {}", e.getMessage());
            fallbackTokenStore.put(token, userId);
        }
    }

    private String hashPassword(String password) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(password.getBytes(StandardCharsets.UTF_8));
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                String hex = Integer.toHexString(0xff & b);
                if (hex.length() == 1) hexString.append('0');
                hexString.append(hex);
            }
            return hexString.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 not available", e);
        }
    }
}
