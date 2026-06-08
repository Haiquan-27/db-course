package com.db.course.dining.service.impl;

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

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Menu service implementation with real MyBatis queries.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MenuServiceImpl implements MenuService {

    private final MenuItemMapper menuItemMapper;
    private final MenuSkuMapper menuSkuMapper;

    @Override
    public MenuItemDetailVO getDishDetail(String dishId) {
        MenuItem item = menuItemMapper.selectById(dishId);
        if (item == null) {
            return null;
        }

        MenuItemDetailVO vo = new MenuItemDetailVO();
        vo.setDishId(item.getDishId());
        vo.setRestaurantId(item.getRestaurantId());
        vo.setName(item.getName());
        vo.setImageUrl(item.getImageUrl());
        vo.setPrice(item.getPrice());
        vo.setOriginalPrice(item.getOriginalPrice());
        vo.setDescription(item.getDescription());
        vo.setTags(item.getTags());
        vo.setTasteTags(item.getTasteTags());
        vo.setCuisineTag(item.getCuisineTag());
        vo.setSalesCount(item.getSalesCount());
        vo.setLikeCount(item.getLikeCount());
        vo.setIsRecommended(item.getIsRecommended());
        vo.setIsAvailable(item.getIsAvailable());

        // Attach SKUs
        List<MenuSku> skus = menuSkuMapper.selectByDishId(dishId);
        List<MenuItemDetailVO.SkuVO> skuVOs = skus.stream()
                .map(s -> new MenuItemDetailVO.SkuVO(
                        s.getSkuId(), s.getSpecName(), s.getPriceDelta()))
                .collect(Collectors.toList());
        vo.setSkus(skuVOs);
        return vo;
    }

    @Override
    public List<MenuItemVO> getHotDishes(String city, int limit) {
        // Uses XML mapper for the complex join query
        return menuItemMapper.selectHotDishesWithRestaurant(city, limit);
    }
}
