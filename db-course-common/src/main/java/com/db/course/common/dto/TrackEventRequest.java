package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * Track event request DTO. Same fields as the TrackEvent entity minus eventId.
 * Used by the track event ingestion API.
 */
@Data
public class TrackEventRequest {

    @NotBlank(message = "device_id is required")
    @JsonProperty("device_id")
    private String deviceId;

    @JsonProperty("user_id")
    private String userId;

    @NotBlank(message = "event_type is required")
    @JsonProperty("event_type")
    private String eventType;

    @JsonProperty("page_url")
    private String pageUrl;

    @JsonProperty("element_id")
    private String elementId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    @JsonProperty("duration_ms")
    private Integer durationMs;

    private String city;

    private String district;

    @JsonProperty("device_type")
    private String deviceType;

    @JsonProperty("os_type")
    private String osType;

    @JsonProperty("extra_data")
    private String extraData;

    @JsonProperty("event_time")
    private LocalDateTime eventTime;

    private String ip;

    @JsonProperty("user_agent")
    private String userAgent;

    @JsonProperty("session_id")
    private String sessionId;

    private String referrer;

    @JsonProperty("utm_source")
    private String utmSource;

    @JsonProperty("utm_medium")
    private String utmMedium;

    @JsonProperty("utm_campaign")
    private String utmCampaign;
}
