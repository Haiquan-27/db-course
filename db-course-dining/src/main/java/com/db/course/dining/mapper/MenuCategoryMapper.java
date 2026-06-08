package com.db.course.dining.mapper;

import com.db.course.common.entity.MenuCategory;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * MyBatis mapper for t_menu_category table.
 */
@Mapper
public interface MenuCategoryMapper {

    @Select("SELECT * FROM t_menu_category WHERE category_id = #{categoryId}")
    MenuCategory selectById(@Param("categoryId") String categoryId);

    @Select("SELECT * FROM t_menu_category WHERE restaurant_id = #{restaurantId} ORDER BY sort_order ASC")
    List<MenuCategory> selectByRestaurantId(@Param("restaurantId") String restaurantId);
}
