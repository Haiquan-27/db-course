package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Login / register result VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class LoginResultVO {

    @JsonProperty("user_id")
    private String userId;

    private String token;

    private String nickname;
}
