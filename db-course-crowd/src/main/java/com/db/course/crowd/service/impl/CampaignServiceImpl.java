package com.db.course.crowd.service.impl;

import com.db.course.common.dto.CampaignDTO;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.AdCampaign;
import com.db.course.crowd.mapper.CampaignMapper;
import com.db.course.crowd.service.CampaignService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class CampaignServiceImpl implements CampaignService {

    private final CampaignMapper campaignMapper;

    @Override
    public PageResult<CampaignDTO> listCampaigns(int page, int size, Integer status, String advertiserId) {
        int offset = (page - 1) * size;
        long total = campaignMapper.countCampaignList(status, advertiserId);
        if (total == 0) {
            return PageResult.empty();
        }
        var list = campaignMapper.selectCampaignList(offset, size, status, advertiserId);
        return PageResult.of(total, list);
    }

    @Override
    public AdCampaign createCampaign(AdCampaign campaign) {
        if (campaign.getCampaignId() == null || campaign.getCampaignId().isEmpty()) {
            campaign.setCampaignId("camp_" + System.currentTimeMillis() + "_" + Integer.toHexString(campaign.hashCode()).substring(0, 4));
        }
        if (campaign.getStatus() == null) {
            campaign.setStatus(1);
        }
        campaignMapper.insertCampaign(campaign);
        log.info("Created campaign: campaignId={}, title={}", campaign.getCampaignId(), campaign.getTitle());
        return campaign;
    }

    @Override
    public boolean updateCampaignStatus(String campaignId, Integer status) {
        int rows = campaignMapper.updateCampaignStatus(campaignId, status);
        if (rows > 0) {
            log.info("Updated campaign status: campaignId={}, status={}", campaignId, status);
            return true;
        }
        log.warn("Campaign not found for status update: campaignId={}", campaignId);
        return false;
    }

    @Override
    public CampaignDTO getCampaignReport(String campaignId) {
        return campaignMapper.selectCampaignById(campaignId);
    }
}
