package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.TrackEventRequest;
import com.db.course.common.entity.SnowflakeIdGenerator;
import com.db.course.dining.service.TrackService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Track event API controller.
 * Called by dine-tracker.js SDK for behaviour tracking.
 */
@RestController
@RequestMapping("/api/v1/track")
@RequiredArgsConstructor
public class TrackController {

    private final TrackService trackService;
    private final SnowflakeIdGenerator snowflakeIdGenerator;

    @PostMapping("/event")
    public ApiResponse<Map<String, String>> receiveEvent(
            @Valid @RequestBody TrackEventRequest request,
            HttpServletRequest httpRequest) {
        enrichFromHttpRequest(request, httpRequest);
        String eventId = trackService.receiveEvent(request);
        return ApiResponse.ok(Collections.singletonMap("event_id", eventId));
    }

    @PostMapping("/batch")
    public ApiResponse<List<String>> receiveBatch(
            @Valid @RequestBody List<TrackEventRequest> requests,
            HttpServletRequest httpRequest) {
        for (TrackEventRequest request : requests) {
            enrichFromHttpRequest(request, httpRequest);
        }
        List<String> ids = trackService.receiveBatch(requests);
        return ApiResponse.ok(ids);
    }

    @GetMapping("/device-id")
    public ApiResponse<Map<String, String>> getDeviceId() {
        String deviceId = trackService.getOrCreateDeviceId();
        return ApiResponse.ok(Collections.singletonMap("device_id", deviceId));
    }

    /**
     * Populate IP and User-Agent from the HTTP request if not already set by the client.
     */
    private void enrichFromHttpRequest(TrackEventRequest request, HttpServletRequest httpRequest) {
        if (request.getIp() == null || request.getIp().isBlank()) {
            String ip = httpRequest.getHeader("X-Forwarded-For");
            if (ip != null && !ip.isBlank()) {
                ip = ip.split(",")[0].trim();
            } else {
                ip = httpRequest.getRemoteAddr();
            }
            request.setIp(ip);
        }
        if (request.getUserAgent() == null || request.getUserAgent().isBlank()) {
            request.setUserAgent(httpRequest.getHeader("User-Agent"));
        }
    }
}
