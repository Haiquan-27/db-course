package com.db.course.crowd.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Full POJO representing an ad creative document as stored in MongoDB (ad_creatives collection)
 * or as JSON in MySQL. The nested Content/Targeting/Stats classes mirror the document structure
 * defined in the design spec section 4.5.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AdCreative {

    private String id;

    @JsonProperty("ad_id")
    private String adId;

    @JsonProperty("advertiser_id")
    private String advertiserId;

    @JsonProperty("campaign_id")
    private String campaignId;

    private String title;

    private Content content;

    private Targeting targeting;

    private Stats stats;

    private String status;

    @JsonProperty("create_time")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss'Z'")
    private LocalDateTime createTime;

    @JsonProperty("update_time")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss'Z'")
    private LocalDateTime updateTime;

    // ========== Nested Classes ==========

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Content {
        private String type; // text / image / video
        private List<ImageSpec> images;
        private String text;
        private String video;

        @JsonProperty("landing_url")
        private String landingUrl;

        @Data
        @Builder
        @NoArgsConstructor
        @AllArgsConstructor
        public static class ImageSpec {
            private String url;
            private Integer width;
            private Integer height;
        }
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Targeting {
        @JsonProperty("crowd_ids")
        private List<String> crowdIds;

        private List<String> cities;

        @JsonProperty("meal_times")
        private List<String> mealTimes;

        @JsonProperty("budget_type")
        private String budgetType; // CPC / CPM / CPA

        @JsonProperty("bid_price")
        private Double bidPrice;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Stats {
        private Long impressions;
        private Long clicks;
        private Long orders;
        private Double spend;
        private Double ctr; // click-through rate
    }
}
