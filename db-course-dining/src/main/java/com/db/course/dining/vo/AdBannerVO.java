package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Ad banner VO for homepage display.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class AdBannerVO {

    @JsonProperty("ad_id")
    private String adId;

    @JsonProperty("campaign_id")
    private String campaignId;

    private String title;

    private String description;

    @JsonProperty("image_url")
    private String imageUrl;

    @JsonProperty("video_url")
    private String videoUrl;

    private String brand;

    @JsonProperty("content_type")
    private String contentType;

    @JsonProperty("advertiser_id")
    private String advertiserId;

    @JsonProperty("restaurant_id")
    private String restaurantId;
}
