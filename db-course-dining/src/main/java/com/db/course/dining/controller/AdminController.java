package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;   // 复用现有统一响应
import com.db.course.dining.config.DefaultBackendService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/admin")
@RequiredArgsConstructor
public class AdminController {
    private final DefaultBackendService defaults;

    @GetMapping("/storage-default")
    public ApiResponse<Map<String,String>> get() {
        return ApiResponse.ok(Map.of("dining", defaults.getPublic("dining")));
    }
    @PostMapping("/storage-default")
    public ApiResponse<Map<String,String>> set(@RequestBody Map<String,String> body) {
        if (body.containsKey("dining")) defaults.setPublic("dining", body.get("dining"));
        return ApiResponse.ok(Map.of("dining", defaults.getPublic("dining")));
    }
}
