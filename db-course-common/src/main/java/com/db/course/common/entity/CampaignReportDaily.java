package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDate;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CampaignReportDaily {

    private Long id;

    @JsonProperty("campaign_id")
    private String campaignId;

    @JsonProperty("stat_date")
    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate statDate;

    private Long impressions;
    private Long clicks;
    private Integer orders;

    private BigDecimal spend;
    private Integer conversions;
}
