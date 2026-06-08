package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.dining.service.UserService;
import com.db.course.dining.service.impl.UserServiceImpl;
import com.db.course.dining.vo.UserBehaviorVO;
import com.db.course.dining.vo.UserProfileVO;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.Collections;
import java.util.Map;

/**
 * User profile API controller.
 */
@RestController
@RequestMapping("/api/v1/users")
@RequiredArgsConstructor
public class UserController {

    private final UserService userService;
    private final UserServiceImpl userServiceImpl;

    @GetMapping("/me")
    public ApiResponse<UserProfileVO> getProfile(@RequestHeader("Authorization") String authHeader) {
        String userId = resolveUserId(authHeader);
        if (userId == null) {
            return ApiResponse.fail("Unauthorized");
        }
        UserProfileVO profile = userService.getUserProfile(userId);
        if (profile == null) {
            return ApiResponse.fail("User not found");
        }
        return ApiResponse.ok(profile);
    }

    @PutMapping("/me/preferences")
    public ApiResponse<Map<String, String>> updatePreferences(
            @RequestBody Map<String, Object> preferences,
            @RequestHeader("Authorization") String authHeader) {
        String userId = resolveUserId(authHeader);
        if (userId == null) {
            return ApiResponse.fail("Unauthorized");
        }
        userService.updatePreferences(userId, preferences != null ? preferences.toString() : "");
        return ApiResponse.ok(Collections.singletonMap("status", "ok"));
    }

    @GetMapping("/me/behavior")
    public ApiResponse<UserBehaviorVO> getBehavior(@RequestHeader("Authorization") String authHeader) {
        String userId = resolveUserId(authHeader);
        if (userId == null) {
            return ApiResponse.fail("Unauthorized");
        }
        UserBehaviorVO behavior = userService.getUserBehavior(userId);
        return ApiResponse.ok(behavior);
    }

    private String resolveUserId(String authHeader) {
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            return null;
        }
        String token = authHeader.substring(7);
        return userServiceImpl.validateToken(token);
    }
}
