package com.db.course.crowd.mapper;

import com.db.course.common.dto.CampaignDTO;
import com.db.course.common.entity.AdCampaign;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface CampaignMapper {

    List<CampaignDTO> selectCampaignList(@Param("offset") int offset,
                                         @Param("limit") int limit,
                                         @Param("status") Integer status,
                                         @Param("advertiserId") String advertiserId);

    long countCampaignList(@Param("status") Integer status,
                           @Param("advertiserId") String advertiserId);

    CampaignDTO selectCampaignById(@Param("campaignId") String campaignId);

    int insertCampaign(AdCampaign campaign);

    int updateCampaignStatus(@Param("campaignId") String campaignId,
                             @Param("status") Integer status);
}
