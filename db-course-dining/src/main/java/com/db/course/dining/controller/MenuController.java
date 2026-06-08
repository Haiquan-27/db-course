package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.dining.service.MenuService;
import com.db.course.dining.vo.MenuItemDetailVO;
import com.db.course.dining.vo.MenuItemVO;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * Menu API controller.
 */
@RestController
@RequestMapping("/api/v1/menu")
@RequiredArgsConstructor
public class MenuController {

    private final MenuService menuService;

    @GetMapping("/items/{dishId}")
    public ApiResponse<MenuItemDetailVO> getDishDetail(@PathVariable String dishId) {
        MenuItemDetailVO detail = menuService.getDishDetail(dishId);
        if (detail == null) {
            return ApiResponse.fail("Dish not found");
        }
        return ApiResponse.ok(detail);
    }

    @GetMapping("/items/hot")
    public ApiResponse<List<MenuItemVO>> getHotDishes(
            @RequestParam(required = false) String city,
            @RequestParam(required = false, defaultValue = "50") int limit) {
        List<MenuItemVO> list = menuService.getHotDishes(city, limit);
        return ApiResponse.ok(list);
    }
}
