package com.db.course.crowd.service.impl;

import com.db.course.common.dto.CampaignDTO;
import com.db.course.common.dto.CampaignReportVO;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.AdCampaign;
import com.db.course.common.entity.CampaignReportDaily;
import com.db.course.common.entity.CampaignReportHourly;
import com.db.course.crowd.mapper.CampaignMapper;
import com.db.course.crowd.mapper.CampaignReportMapper;
import com.db.course.crowd.service.CampaignService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class CampaignServiceImpl implements CampaignService {

    private final CampaignMapper campaignMapper;
    private final CampaignReportMapper campaignReportMapper;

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
        // ad_id 必须补上：投放列表/报表的效果列都是 LEFT JOIN t_ad_creative ON c.ad_id = ac.ad_id 取的，
        // 新建表单里没有 ad_id 字段 → 不补就是 NULL → 自己新建的投放点进列表后
        // 展示/点击/CTR/消耗全是 0 或 '-'，报表页也永远"暂无报表数据"（看着像刚建就坏了）。
        // 命名沿用种子数据的约定：ad_<advertiser_id>_<campaign_id>。
        if ((campaign.getAdId() == null || campaign.getAdId().isEmpty())
                && campaign.getAdvertiserId() != null && !campaign.getAdvertiserId().isEmpty()) {
            campaign.setAdId("ad_" + campaign.getAdvertiserId() + "_" + campaign.getCampaignId());
        }
        if (campaign.getStatus() == null) {
            campaign.setStatus(1);
        }
        campaignMapper.insertCampaign(campaign);
        log.info("Created campaign: campaignId={}, title={}, adId={}",
                campaign.getCampaignId(), campaign.getTitle(), campaign.getAdId());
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
    public CampaignReportVO getCampaignReport(String campaignId) {
        CampaignDTO campaign = campaignMapper.selectCampaignById(campaignId);
        if (campaign == null) {
            return null;
        }

        List<CampaignReportDaily> daily = campaignReportMapper.selectDailyByCampaignId(campaignId);
        List<CampaignReportHourly> hourly = campaignReportMapper.selectHourlyByCampaignId(campaignId);

        // Compute totals from daily data
        long totalImpressions = 0;
        long totalClicks = 0;
        BigDecimal totalSpend = BigDecimal.ZERO;
        int totalConversions = 0;

        for (CampaignReportDaily d : daily) {
            totalImpressions += d.getImpressions() != null ? d.getImpressions() : 0;
            totalClicks += d.getClicks() != null ? d.getClicks() : 0;
            totalSpend = totalSpend.add(d.getSpend() != null ? d.getSpend() : BigDecimal.ZERO);
            totalConversions += d.getConversions() != null ? d.getConversions() : 0;
        }

        // Also include totals from the campaign's ad_creative stats if no daily data
        if (daily.isEmpty()) {
            totalImpressions = campaign.getImpressions() != null ? campaign.getImpressions() : 0;
            totalClicks = campaign.getClicks() != null ? campaign.getClicks() : 0;
            totalSpend = campaign.getSpend() != null ? campaign.getSpend() : BigDecimal.ZERO;
        }

        BigDecimal ctr = BigDecimal.ZERO;
        if (totalImpressions > 0) {
            ctr = BigDecimal.valueOf(totalClicks)
                    .multiply(BigDecimal.valueOf(100))
                    .divide(BigDecimal.valueOf(totalImpressions), 2, RoundingMode.HALF_UP);
        }

        BigDecimal roi = BigDecimal.ZERO;
        if (totalSpend.compareTo(BigDecimal.ZERO) > 0 && totalConversions > 0) {
            roi = BigDecimal.valueOf(totalConversions * 85L)
                    .divide(totalSpend, 1, RoundingMode.HALF_UP);
        }

        return CampaignReportVO.builder()
                .campaignId(campaign.getCampaignId())
                .advertiserName(campaign.getAdvertiserName())
                .title(campaign.getTitle())
                .contentType(campaign.getContentType())
                .budget(campaign.getBudget())
                .status(campaign.getStatus())
                .startTime(campaign.getStartTime() != null ? campaign.getStartTime().toString() : null)
                .endTime(campaign.getEndTime() != null ? campaign.getEndTime().toString() : null)
                .totalImpressions(totalImpressions)
                .totalClicks(totalClicks)
                .totalSpend(totalSpend)
                .totalConversions(totalConversions)
                .ctr(ctr)
                .roi(roi)
                .daily(daily)
                .hourly(hourly)
                .build();
    }
}
