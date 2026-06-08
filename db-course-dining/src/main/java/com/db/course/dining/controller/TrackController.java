package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.TrackEventRequest;
import com.db.course.common.entity.SnowflakeIdGenerator;
import com.db.course.dining.service.TrackService;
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
    public ApiResponse<Map<String, String>> receiveEvent(@Valid @RequestBody TrackEventRequest request) {
        String eventId = trackService.receiveEvent(request);
        return ApiResponse.ok(Collections.singletonMap("event_id", eventId));
    }

    @PostMapping("/batch")
    public ApiResponse<List<String>> receiveBatch(@Valid @RequestBody List<TrackEventRequest> requests) {
        List<String> ids = trackService.receiveBatch(requests);
        return ApiResponse.ok(ids);
    }

    @GetMapping("/device-id")
    public ApiResponse<Map<String, String>> getDeviceId() {
        String deviceId = trackService.getOrCreateDeviceId();
        return ApiResponse.ok(Collections.singletonMap("device_id", deviceId));
    }
}
