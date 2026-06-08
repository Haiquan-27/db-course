package com.db.course.dining.service;

import com.db.course.common.dto.LoginRequest;
import com.db.course.common.dto.RegisterRequest;
import com.db.course.dining.vo.LoginResultVO;
import com.db.course.dining.vo.UserBehaviorVO;
import com.db.course.dining.vo.UserProfileVO;

/**
 * Service interface for user operations.
 */
public interface UserService {

    /**
     * Register a new user.
     */
    LoginResultVO register(RegisterRequest request, String deviceId);

    /**
     * Login user.
     */
    LoginResultVO login(LoginRequest request);

    /**
     * Get user profile.
     */
    UserProfileVO getUserProfile(String userId);

    /**
     * Update user preferences.
     */
    void updatePreferences(String userId, String preferences);

    /**
     * Get user behavior summary.
     */
    UserBehaviorVO getUserBehavior(String userId);
}
