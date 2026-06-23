package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * Track event entity mapping to t_track_event table and the core data model
 * for the entire pipeline (Flume, Kafka, Flink, Hive, Spark).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class TrackEvent {

    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("device_id")
    private String deviceId;

    @JsonProperty("user_id")
    private String userId;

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
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS")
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

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    /** Serialize to JSON string (used by Flink HDFS sink). */
    public String toJson() {
        try {
            return JSON_MAPPER.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize TrackEvent to JSON", e);
        }
    }
}
