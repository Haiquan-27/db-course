package com.db.course.dining.service.impl.cache;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.entity.MenuItem;
import com.db.course.common.entity.MenuSku;
import com.db.course.dining.mapper.MenuItemMapper;
import com.db.course.dining.mapper.MenuSkuMapper;
import com.db.course.dining.service.MenuService;
import com.db.course.dining.vo.MenuItemDetailVO;
import com.db.course.dining.vo.MenuItemVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;

/** Redis cache-aside 实现 —— cached 维度。 */
@Slf4j
@Service
@StorageBackend("cached")
@RequiredArgsConstructor
public class MenuServiceCacheImpl implements MenuService {
    private final MenuItemMapper menuItemMapper;
    private final MenuSkuMapper menuSkuMapper;
    private final StringRedisTemplate redis;
    private final ObjectMapper json = new ObjectMapper();
    private static final Duration TTL = Duration.ofMinutes(10);

    @Override public MenuItemDetailVO getDishDetail(String dishId) {
        String key = "menu:dish:" + dishId;
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit, MenuItemDetailVO.class);
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        MenuItemDetailVO vo = loadDishDetail(dishId);   // 回源
        if (vo != null) {
            try { redis.opsForValue().set(key, json.writeValueAsString(vo), TTL); }
            catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        }
        return vo;
    }
    private MenuItemDetailVO loadDishDetail(String dishId) {
        MenuItem item = menuItemMapper.selectById(dishId);
        if (item == null) return null;
        MenuItemDetailVO vo = new MenuItemDetailVO();
        vo.setDishId(item.getDishId()); vo.setRestaurantId(item.getRestaurantId());
        vo.setName(item.getName()); vo.setImageUrl(item.getImageUrl());
        vo.setPrice(item.getPrice()); vo.setOriginalPrice(item.getOriginalPrice());
        vo.setDescription(item.getDescription()); vo.setTags(item.getTags());
        vo.setTasteTags(item.getTasteTags()); vo.setCuisineTag(item.getCuisineTag());
        vo.setSalesCount(item.getSalesCount()); vo.setLikeCount(item.getLikeCount());
        vo.setIsRecommended(item.getIsRecommended()); vo.setIsAvailable(item.getIsAvailable());
        List<MenuSku> skus = menuSkuMapper.selectByDishId(dishId);
        vo.setSkus(skus.stream().map(s -> new MenuItemDetailVO.SkuVO(
                s.getSkuId(), s.getSpecName(), s.getPriceDelta())).collect(Collectors.toList()));
        return vo;
    }
    @Override public List<MenuItemVO> getHotDishes(String city, int limit) {
        String key = "menu:hot:" + city + ":" + limit;
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit,
                    json.getTypeFactory().constructCollectionType(List.class, MenuItemVO.class));
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        List<MenuItemVO> list = menuItemMapper.selectHotDishesWithRestaurant(city, limit);
        try { redis.opsForValue().set(key, json.writeValueAsString(list), TTL); }
        catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        return list;
    }
}
