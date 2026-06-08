package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Ad campaign entity mapping to t_ad_campaign table.
 * Links an advertiser's ad creative to a target crowd packet.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class AdCampaign {

    @JsonProperty("campaign_id")
    private String campaignId;

    @JsonProperty("advertiser_id")
    private String advertiserId;

    @JsonProperty("ad_id")
    private String adId;

    @JsonProperty("crowd_id")
    private String crowdId;

    private String title;

    @JsonProperty("content_type")
    private String contentType;

    private BigDecimal budget;

    @JsonProperty("start_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime startTime;

    @JsonProperty("end_time")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime endTime;

    private Integer status;
}
