package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * Registered user entity mapping to t_user table.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class User {

    @JsonProperty("user_id")
    private String userId;

    private String phone;

    private String nickname;

    @JsonProperty("avatar_url")
    private String avatarUrl;

    private String city;

    private String district;

    @JsonProperty("register_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime registerTime;

    @JsonProperty("preferences_json")
    private String preferencesJson;
}
