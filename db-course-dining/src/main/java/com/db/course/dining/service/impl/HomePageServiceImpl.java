package com.db.course.dining.service.impl;

import com.db.course.dining.mapper.AdCampaignMapper;
import com.db.course.dining.mapper.RestaurantMapper;
import com.db.course.dining.service.HomePageService;
import com.db.course.dining.vo.AdBannerVO;
import com.db.course.dining.vo.CuisineVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Homepage data service implementation.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HomePageServiceImpl implements HomePageService {

    private final AdCampaignMapper adCampaignMapper;
    private final RestaurantMapper restaurantMapper;

    @Override
    public List<AdBannerVO> getActiveAds(int limit) {
        List<Map<String, Object>> rows = adCampaignMapper.selectActiveCampaignsWithAdvertiser(limit);
        return rows.stream().map(row -> {
            AdBannerVO vo = new AdBannerVO();
            vo.setAdId((String) row.get("ad_id"));
            vo.setCampaignId((String) row.get("campaign_id"));
            vo.setTitle((String) row.get("title"));
            String brand = (String) row.get("advertiser_brand");
            String title = (String) row.get("title");
            vo.setDescription(brand != null ? brand + " · " + title : title);
            vo.setImageUrl("");
            vo.setBrand(brand);
            vo.setContentType((String) row.get("content_type"));
            vo.setAdvertiserId((String) row.get("advertiser_id"));
            vo.setRestaurantId((String) row.get("restaurant_id"));
            return vo;
        }).collect(Collectors.toList());
    }

    @Override
    public List<String> getHotKeywords(int limit) {
        List<Map<String, Object>> rows = restaurantMapper.selectCuisineTypes(limit);
        return rows.stream()
                .map(row -> (String) row.get("cuisine_type"))
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    @Override
    public List<CuisineVO> getCuisines() {
        List<Map<String, Object>> rows = restaurantMapper.selectCuisineTypes(50);
        return rows.stream().map(row -> {
            String cuisine = (String) row.get("cuisine_type");
            Number count = (Number) row.get("restaurant_count");
            return new CuisineVO(cuisine, cuisine, count != null ? count.intValue() : 0);
        }).filter(vo -> vo.getKey() != null)
          .collect(Collectors.toList());
    }

    @Override
    public List<String> getDistricts() {
        return restaurantMapper.selectDistricts();
    }
}
