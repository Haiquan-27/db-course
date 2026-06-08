package com.db.course.dining.mapper;

import com.db.course.common.entity.MenuItem;
import com.db.course.dining.vo.MenuItemVO;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * MyBatis mapper for t_menu_item table.
 */
@Mapper
public interface MenuItemMapper {

    @Select("SELECT * FROM t_menu_item WHERE dish_id = #{dishId}")
    MenuItem selectById(@Param("dishId") String dishId);

    @Select("SELECT * FROM t_menu_item WHERE restaurant_id = #{restaurantId} ORDER BY sort_order ASC")
    List<MenuItem> selectByRestaurantId(@Param("restaurantId") String restaurantId);

    @Select("SELECT * FROM t_menu_item WHERE restaurant_id = #{restaurantId} AND category_id = #{categoryId} ORDER BY sort_order ASC")
    List<MenuItem> selectByRestaurantAndCategory(@Param("restaurantId") String restaurantId,
                                                  @Param("categoryId") String categoryId);

    @Select("<script>"
            + "SELECT m.*, r.name AS restaurant_name FROM t_menu_item m "
            + "JOIN t_restaurant r ON m.restaurant_id = r.restaurant_id "
            + "WHERE m.is_available = 1 AND r.is_open = 1"
            + "<if test='city != null and city != \"\"'> AND r.city = #{city}</if>"
            + "ORDER BY m.sales_count DESC, m.like_count DESC LIMIT #{limit}"
            + "</script>")
    List<MenuItem> selectHotDishes(@Param("city") String city, @Param("limit") int limit);

    @Select("SELECT COUNT(*) FROM t_menu_item WHERE restaurant_id = #{restaurantId}")
    int countByRestaurantId(@Param("restaurantId") String restaurantId);

    /**
     * Select hot dishes with restaurant join. Mapped via XML.
     */
    List<MenuItemVO> selectHotDishesWithRestaurant(@Param("city") String city, @Param("limit") int limit);
}
