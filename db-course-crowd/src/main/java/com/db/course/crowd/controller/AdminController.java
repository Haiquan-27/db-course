package com.db.course.crowd.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.crowd.config.DefaultBackendService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import java.util.HashMap;
import java.util.Map;

/**
 * Admin endpoint to read/update the default storage backend per dimension
 * (crowd/graph/ad). When {@code X-Student-Id} is present and non-blank,
 * operations target that student's override; otherwise they target the
 * public default.
 */
@RestController
@RequestMapping("/api/admin")
@RequiredArgsConstructor
public class AdminController {
    private final DefaultBackendService defaults;

    @GetMapping("/storage-default")
    public ApiResponse<Map<String, String>> get(
            @RequestHeader(value = "X-Student-Id", required = false) String sid) {
        Map<String, String> r = new HashMap<>();
        r.put("crowd", sid != null ? defaults.getCrowd(sid) : defaults.getPublic("crowd"));
        r.put("graph", sid != null ? defaults.getGraph(sid) : defaults.getPublic("graph"));
        r.put("ad",    sid != null ? defaults.getAd(sid)    : defaults.getPublic("ad"));
        return ApiResponse.ok(r);
    }

    @PostMapping("/storage-default")
    public ApiResponse<Map<String, String>> set(
            @RequestHeader(value = "X-Student-Id", required = false) String sid,
            @RequestBody Map<String, String> body) {
        for (Map.Entry<String, String> e : body.entrySet()) {
            if (sid != null && !sid.isBlank()) {
                defaults.setStudent(sid, e.getKey(), e.getValue());
            } else {
                defaults.setPublic(e.getKey(), e.getValue());
            }
        }
        return get(sid);
    }
}
