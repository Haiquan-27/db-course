package com.db.course.common.dto;

import jakarta.validation.constraints.NotBlank;
import lombok.Data;

/**
 * User registration request DTO.
 */
@Data
public class RegisterRequest {

    @NotBlank(message = "phone is required")
    private String phone;

    @NotBlank(message = "password is required")
    private String password;

    @NotBlank(message = "nickname is required")
    private String nickname;

    private String city;

    private String district;
}
