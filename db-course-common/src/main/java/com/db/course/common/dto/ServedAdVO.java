package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 定向投放服务返回的广告(给食客展示 + 给压测看命中信息)。
 * <p>
 * 除展示字段外,带 matched_crowd_id(命中的定向人群)、lookalike(是否图扩展间接命中)、
 * backend(用了哪种存储策略:polyglot/mysql),便于压测对比 + Grafana 归因。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ServedAdVO {

    @JsonProperty("ad_id")
    private String adId;

    @JsonProperty("campaign_id")
    private String campaignId;

    private String title;

    @JsonProperty("advertiser_id")
    private String advertiserId;

    private String brand;

    @JsonProperty("image_url")
    private String imageUrl;

    @JsonProperty("content_type")
    private String contentType;

    @JsonProperty("bid_price")
    private Double bidPrice;

    /** 命中的定向人群 id(该用户在此人群中,广告 targeting.crowd_ids 含它)。 */
    @JsonProperty("matched_crowd_id")
    private String matchedCrowdId;

    /** true=直接命中该用户;false=通过图扩展找相似用户间接命中(lookalike)。 */
    private boolean lookalike;

    /** 用了哪种存储策略:polyglot(HBase+Neo4j+Mongo) / mysql(全 MySQL)。 */
    private String backend;

    /** 无任何匹配时的通用 fallback 标记(true 表示这条不是定向命中,是兜底 Top-N)。 */
    @JsonProperty("fallback")
    private boolean fallback;
}
