package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DashboardStatsVO {

    @JsonProperty("today_events")
    private long todayEvents;

    @JsonProperty("active_devices")
    private long activeDevices;

    @JsonProperty("online_devices")
    private long onlineDevices;

    @JsonProperty("crowd_count")
    private long crowdCount;
}
