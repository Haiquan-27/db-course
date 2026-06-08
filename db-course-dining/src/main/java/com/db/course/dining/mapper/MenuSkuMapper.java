package com.db.course.dining.mapper;

import com.db.course.common.entity.MenuSku;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * MyBatis mapper for t_menu_sku table.
 */
@Mapper
public interface MenuSkuMapper {

    @Select("SELECT * FROM t_menu_sku WHERE sku_id = #{skuId}")
    MenuSku selectById(@Param("skuId") String skuId);

    @Select("SELECT * FROM t_menu_sku WHERE dish_id = #{dishId}")
    List<MenuSku> selectByDishId(@Param("dishId") String dishId);
}
