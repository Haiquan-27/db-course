package com.db.course.dining.service.impl;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.dining.service.MenuService;
import com.db.course.dining.vo.MenuItemDetailVO;
import com.db.course.dining.vo.MenuItemVO;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
@Primary   // cache/scan/router 三个 MenuService bean 中，controller 注入优先选 Router
public class MenuServiceRouter extends BackendRouter<MenuService> implements MenuService {
    public MenuServiceRouter(List<MenuService> impls) { super(impls, "cached"); }

    @Override public MenuItemDetailVO getDishDetail(String dishId) {
        return select(StorageContext.getDiningCache()).getDishDetail(dishId);
    }
    @Override public List<MenuItemVO> getHotDishes(String city, int limit) {
        return select(StorageContext.getDiningCache()).getHotDishes(city, limit);
    }
}
