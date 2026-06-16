package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * User profile VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class UserProfileVO {

    @JsonProperty("user_id")
    private String userId;

    private String phone;

    private String nickname;

    @JsonProperty("avatar_url")
    private String avatarUrl;

    private String city;

    private String district;

    private Map<String, Object> preferences;
}
