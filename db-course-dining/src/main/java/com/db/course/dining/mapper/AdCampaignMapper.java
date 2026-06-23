package com.db.course.dining.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;
import java.util.Map;

/**
 * MyBatis mapper for t_ad_campaign and t_advertiser tables.
 */
@Mapper
public interface AdCampaignMapper {

    List<Map<String, Object>> selectActiveCampaignsWithAdvertiser(@Param("limit") int limit);
}
