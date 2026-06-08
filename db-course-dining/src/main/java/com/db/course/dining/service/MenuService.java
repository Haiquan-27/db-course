package com.db.course.dining.service;

import com.db.course.dining.vo.MenuItemDetailVO;
import com.db.course.dining.vo.MenuItemVO;

import java.util.List;

/**
 * Service interface for menu/dish operations.
 */
public interface MenuService {

    /**
     * Get dish detail with SKU variants.
     */
    MenuItemDetailVO getDishDetail(String dishId);

    /**
     * Get hot dishes list.
     */
    List<MenuItemVO> getHotDishes(String city, int limit);
}
