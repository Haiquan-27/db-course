package com.db.course.crowd.service;

import com.db.course.common.dto.CampaignDTO;
import com.db.course.common.dto.CampaignReportVO;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.AdCampaign;

public interface CampaignService {

    PageResult<CampaignDTO> listCampaigns(int page, int size, Integer status, String advertiserId);

    AdCampaign createCampaign(AdCampaign campaign);

    boolean updateCampaignStatus(String campaignId, Integer status);

    CampaignReportVO getCampaignReport(String campaignId);
}
