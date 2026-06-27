package com.db.course.dining.service.impl.scan;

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
import org.springframework.stereotype.Service;
import java.util.List;
import java.util.stream.Collectors;

/** 纯 MySQL 实现（无 Redis 缓存）—— nocached 维度。 */
@Slf4j
@Service
@StorageBackend("nocached")
@RequiredArgsConstructor
public class MenuServiceScanImpl implements MenuService {
    private final MenuItemMapper menuItemMapper;
    private final MenuSkuMapper menuSkuMapper;

    @Override public MenuItemDetailVO getDishDetail(String dishId) {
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
        return menuItemMapper.selectHotDishesWithRestaurant(city, limit);
    }
}
