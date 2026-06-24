package com.db.course.dining.service.impl;

import com.db.course.common.dto.LoginRequest;
import com.db.course.common.dto.RegisterRequest;
import com.db.course.common.entity.SnowflakeIdGenerator;
import com.db.course.common.entity.User;
import com.db.course.dining.mapper.IdMappingMapper;
import com.db.course.dining.mapper.OrderMapper;
import com.db.course.dining.mapper.TrackEventMapper;
import com.db.course.dining.mapper.UserMapper;
import com.db.course.dining.service.UserService;
import com.db.course.dining.vo.LoginResultVO;
import com.db.course.dining.vo.UserBehaviorVO;
import com.db.course.dining.vo.UserProfileVO;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class UserServiceImpl implements UserService {

    private final UserMapper userMapper;
    private final IdMappingMapper idMappingMapper;
    private final OrderMapper orderMapper;
    private final TrackEventMapper trackEventMapper;
    private final SnowflakeIdGenerator snowflakeIdGenerator;
    private final org.springframework.data.redis.core.StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    private final java.util.concurrent.ConcurrentHashMap<String, String> fallbackTokenStore = new java.util.concurrent.ConcurrentHashMap<>();

    private static final String TOKEN_KEY_PREFIX = "db-course:token:";
    private static final long TOKEN_TTL_SECONDS = 604800;

    @Override
    @Transactional
    public LoginResultVO register(RegisterRequest request, String deviceId) {
        if (userMapper.countByPhone(request.getPhone()) > 0) {
            throw new IllegalArgumentException("Phone number already registered: " + request.getPhone());
        }

        String userId = snowflakeIdGenerator.nextIdStr("u_");
        LocalDateTime now = LocalDateTime.now();

        User user = new User();
        user.setUserId(userId);
        user.setPhone(request.getPhone());
        user.setNickname(request.getNickname());
        user.setCity(request.getCity());
        user.setDistrict(request.getDistrict());
        user.setRegisterTime(now);
        userMapper.insert(user);

        String passwordHash = hashPassword(request.getPassword());
        userMapper.updatePassword(userId, passwordHash);

        String token = UUID.randomUUID().toString().replace("-", "");
        storeToken(token, userId);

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
        String passwordHash = hashPassword(request.getPassword());
        String storedHash = userMapper.selectPasswordByUserId(user.getUserId());
        if (storedHash == null || !storedHash.equals(passwordHash)) {
            throw new IllegalArgumentException("Invalid password");
        }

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
        vo.setPreferences(parsePreferencesJson(user.getPreferencesJson()));
        return vo;
    }

    @Override
    @Transactional
    public void updatePreferences(String userId, String preferences) {
        log.info("Update preferences: userId={}, preferences={}", userId, preferences);
        userMapper.updatePreferencesJson(userId, preferences);
    }

    @Override
    public UserBehaviorVO getUserBehavior(String userId) {
        UserBehaviorVO vo = new UserBehaviorVO();

        List<Map<String, Object>> recentViews = trackEventMapper.selectRecentViewsByUserId(userId, 10);
        List<UserBehaviorVO.ViewRecord> viewRecords = recentViews.stream().map(row -> {
            UserBehaviorVO.ViewRecord r = new UserBehaviorVO.ViewRecord();
            r.setRestaurantId((String) row.get("restaurant_id"));
            r.setRestaurantName((String) row.get("restaurant_name"));
            Object eventTime = row.get("event_time");
            if (eventTime != null) {
                String timeStr;
                if (eventTime instanceof java.sql.Timestamp ts) {
                    timeStr = ts.toLocalDateTime()
                            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                } else if (eventTime instanceof LocalDateTime ldt) {
                    timeStr = ldt.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                } else {
                    timeStr = eventTime.toString();
                }
                r.setViewTime(timeStr);
            }
            return r;
        }).toList();
        vo.setRecentViews(viewRecords);

        List<String> recentSearches = trackEventMapper.selectRecentSearchKeywordsByUserId(userId, 10);
        vo.setRecentSearches(recentSearches);

        Map<String, Object> agg = orderMapper.aggregateUserOrderStats(userId);
        Map<String, Integer> statusDistribution = new HashMap<>();
        String[] statuses = {"pending", "paid", "cooking", "delivering",
                "completed", "cancelled", "refunded"};
        for (String s : statuses) {
            statusDistribution.put(s, toInt(agg == null ? null : agg.get("status_" + s)));
        }

        int totalOrders = toInt(agg == null ? null : agg.get("total_orders"));
        BigDecimal totalSpend = toBigDecimal(agg == null ? null : agg.get("total_spend"));

        UserBehaviorVO.OrderStats stats = new UserBehaviorVO.OrderStats(
                totalOrders,
                totalSpend != null ? totalSpend.toPlainString() : "0.00",
                statusDistribution
        );
        vo.setOrderStats(stats);
        return vo;
    }

    private static int toInt(Object v) {
        if (v == null) return 0;
        if (v instanceof Number n) return n.intValue();
        try { return Integer.parseInt(v.toString()); } catch (NumberFormatException e) { return 0; }
    }

    private static BigDecimal toBigDecimal(Object v) {
        if (v == null) return BigDecimal.ZERO;
        if (v instanceof BigDecimal bd) return bd;
        if (v instanceof Number n) return BigDecimal.valueOf(n.doubleValue());
        try { return new BigDecimal(v.toString()); } catch (NumberFormatException e) { return BigDecimal.ZERO; }
    }

    public String validateToken(String token) {
        try {
            String userId = redisTemplate.opsForValue().get(TOKEN_KEY_PREFIX + token);
            if (userId != null) {
                return userId;
            }
        } catch (Exception e) {
            log.warn("Redis token lookup failed, using in-memory fallback (single-pod only!): {}", e.getMessage());
        }
        String fallbackUserId = fallbackTokenStore.get(token);
        if (fallbackUserId != null) {
            // Lazy self-heal: a token that fell into the in-memory fallback because Redis was
            // briefly unavailable at login time gets promoted back to Redis on the next
            // authenticated request. This keeps the token valid across pod restarts and other
            // pods once Redis recovers, instead of silently expiring when the holding pod dies.
            try {
                redisTemplate.opsForValue().set(TOKEN_KEY_PREFIX + token, fallbackUserId, TOKEN_TTL_SECONDS, TimeUnit.SECONDS);
                fallbackTokenStore.remove(token);
                log.info("Token promoted from in-memory fallback to Redis. token={} userId={}", token, fallbackUserId);
            } catch (Exception e) {
                log.warn("Token still in in-memory fallback only (Redis self-heal write failed). token={} userId={}",
                        token, fallbackUserId);
            }
        }
        return fallbackUserId;
    }

    private Map<String, Object> parsePreferencesJson(String json) {
        if (json == null || json.isEmpty()) {
            return Collections.emptyMap();
        }
        try {
            return objectMapper.readValue(json, new TypeReference<Map<String, Object>>() {});
        } catch (JsonProcessingException e) {
            log.debug("Failed to parse preferences JSON: {}", e.getMessage());
            return Collections.emptyMap();
        }
    }

    private void storeToken(String token, String userId) {
        try {
            redisTemplate.opsForValue().set(TOKEN_KEY_PREFIX + token, userId, TOKEN_TTL_SECONDS, TimeUnit.SECONDS);
            // Verify the write actually landed. A silent SET failure (Redis briefly unreachable
            // mid-call, master failover, etc.) otherwise leaves the token only in this pod's
            // in-memory fallback, where it dies on restart and is invisible to other pods.
            // The lazy self-heal in validateToken() promotes it back to Redis once reachable.
            if (redisTemplate.opsForValue().get(TOKEN_KEY_PREFIX + token) == null) {
                log.warn("Token SET did not persist to Redis, caching in in-memory fallback. token={}", token);
                fallbackTokenStore.put(token, userId);
            }
        } catch (Exception e) {
            log.warn("Redis token store failed, using in-memory fallback (single-pod only!): {}", e.getMessage());
            fallbackTokenStore.put(token, userId);
        }
    }

    @jakarta.annotation.PostConstruct
    public void logRedisHealthOnStartup() {
        try {
            String pong = redisTemplate.getConnectionFactory().getConnection().ping();
            log.info("Redis token store connected: {}", pong);
        } catch (Exception e) {
            log.error("Redis UNAVAILABLE at startup — token storage will use in-memory fallback. " +
                    "Multi-pod deployments WILL break authentication. Reason: {}", e.getMessage());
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
