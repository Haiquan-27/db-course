package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CampaignReportHourly {

    private Long id;

    @JsonProperty("campaign_id")
    private String campaignId;

    @JsonProperty("stat_hour")
    private String statHour;

    private Long impressions;
    private Long clicks;
}
