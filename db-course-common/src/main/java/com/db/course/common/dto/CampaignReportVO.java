package com.db.course.common.dto;

import com.db.course.common.entity.CampaignReportDaily;
import com.db.course.common.entity.CampaignReportHourly;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CampaignReportVO {

    @JsonProperty("campaign_id")
    private String campaignId;

    @JsonProperty("advertiser_name")
    private String advertiserName;

    private String title;

    @JsonProperty("content_type")
    private String contentType;

    private BigDecimal budget;

    @JsonProperty("total_impressions")
    private Long totalImpressions;

    @JsonProperty("total_clicks")
    private Long totalClicks;

    @JsonProperty("total_spend")
    private BigDecimal totalSpend;

    @JsonProperty("total_conversions")
    private Integer totalConversions;

    private BigDecimal ctr;
    private BigDecimal roi;
    private Integer status;

    @JsonProperty("start_time")
    private String startTime;

    @JsonProperty("end_time")
    private String endTime;

    private List<CampaignReportDaily> daily;
    private List<CampaignReportHourly> hourly;
}
