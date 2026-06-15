package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CampaignDTO {

    @JsonProperty("campaign_id")
    private String campaignId;

    @JsonProperty("advertiser_id")
    private String advertiserId;

    @JsonProperty("advertiser_name")
    private String advertiserName;

    @JsonProperty("ad_id")
    private String adId;

    @JsonProperty("crowd_id")
    private String crowdId;

    @JsonProperty("crowd_name")
    private String crowdName;

    private String title;

    @JsonProperty("content_type")
    private String contentType;

    private BigDecimal budget;

    @JsonProperty("start_time")
    private LocalDateTime startTime;

    @JsonProperty("end_time")
    private LocalDateTime endTime;

    private Integer status;

    // Stats fields parsed from ad_creative.stats JSON
    @JsonProperty("impressions")
    private Long impressions;

    @JsonProperty("clicks")
    private Long clicks;

    @JsonProperty("orders")
    private Long orders;

    @JsonProperty("spend")
    private BigDecimal spend;

    @JsonProperty("ctr")
    private BigDecimal ctr;
}
