package com.db.course.crowd.mapper;

import com.db.course.common.entity.CampaignReportDaily;
import com.db.course.common.entity.CampaignReportHourly;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface CampaignReportMapper {

    List<CampaignReportDaily> selectDailyByCampaignId(@Param("campaignId") String campaignId);

    List<CampaignReportHourly> selectHourlyByCampaignId(@Param("campaignId") String campaignId);
}
