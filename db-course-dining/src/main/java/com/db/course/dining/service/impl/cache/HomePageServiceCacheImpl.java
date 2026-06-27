package com.db.course.dining.service.impl.cache;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.dining.mapper.AdCampaignMapper;
import com.db.course.dining.mapper.RestaurantMapper;
import com.db.course.dining.service.HomePageService;
import com.db.course.dining.service.impl.HomePageAdUrlUtil;
import com.db.course.dining.vo.AdBannerVO;
import com.db.course.dining.vo.CuisineVO;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/** Redis cache-aside 实现 —— cached 维度。聚合首页各列表分别缓存。 */
@Slf4j
@Service
@StorageBackend("cached")
@RequiredArgsConstructor
public class HomePageServiceCacheImpl implements HomePageService {

    private final AdCampaignMapper adCampaignMapper;
    private final RestaurantMapper restaurantMapper;
    private final StringRedisTemplate redis;

    private final ObjectMapper json = new ObjectMapper();
    private static final Duration TTL = Duration.ofMinutes(10);

    @Override
    public List<AdBannerVO> getActiveAds(int limit) {
        String key = "homepage:ads:" + limit;
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit, new TypeReference<List<AdBannerVO>>() {});
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        List<Map<String, Object>> rows = adCampaignMapper.selectActiveCampaignsWithAdvertiser(limit);
        List<AdBannerVO> list = rows.stream().map(this::toAdBanner).collect(Collectors.toList());
        try { redis.opsForValue().set(key, json.writeValueAsString(list), TTL); }
        catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        return list;
    }

    @Override
    public List<String> getHotKeywords(int limit) {
        String key = "homepage:keywords:" + limit;
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit, new TypeReference<List<String>>() {});
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        List<Map<String, Object>> rows = restaurantMapper.selectCuisineTypes(limit);
        List<String> list = rows.stream()
                .map(row -> (String) row.get("cuisine_type"))
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        try { redis.opsForValue().set(key, json.writeValueAsString(list), TTL); }
        catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        return list;
    }

    @Override
    public List<CuisineVO> getCuisines() {
        String key = "homepage:cuisines";
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit, new TypeReference<List<CuisineVO>>() {});
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        List<Map<String, Object>> rows = restaurantMapper.selectCuisineTypes(50);
        List<CuisineVO> list = rows.stream().map(row -> {
            String cuisine = (String) row.get("cuisine_type");
            Number count = (Number) row.get("restaurant_count");
            return new CuisineVO(cuisine, cuisine, count != null ? count.intValue() : 0);
        }).filter(vo -> vo.getKey() != null).collect(Collectors.toList());
        try { redis.opsForValue().set(key, json.writeValueAsString(list), TTL); }
        catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        return list;
    }

    @Override
    public List<String> getDistricts() {
        String key = "homepage:districts";
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit, new TypeReference<List<String>>() {});
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        List<String> list = restaurantMapper.selectDistricts();
        try { redis.opsForValue().set(key, json.writeValueAsString(list), TTL); }
        catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        return list;
    }

    private AdBannerVO toAdBanner(Map<String, Object> row) {
        AdBannerVO vo = new AdBannerVO();
        String adId = (String) row.get("ad_id");
        vo.setAdId(adId);
        vo.setCampaignId((String) row.get("campaign_id"));
        vo.setTitle((String) row.get("title"));
        String brand = (String) row.get("advertiser_brand");
        String title = (String) row.get("title");
        vo.setDescription(brand != null ? brand + " · " + title : title);
        vo.setImageUrl(HomePageAdUrlUtil.imageUrlFor(adId));
        if ("video".equals(row.get("content_type"))) {
            vo.setVideoUrl(HomePageAdUrlUtil.videoUrlFor(adId));
        }
        vo.setBrand(brand);
        vo.setContentType((String) row.get("content_type"));
        vo.setAdvertiserId((String) row.get("advertiser_id"));
        vo.setRestaurantId((String) row.get("restaurant_id"));
        return vo;
    }
}
