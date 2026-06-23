package com.db.course.dining.mapper;

import com.db.course.common.entity.Restaurant;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * MyBatis mapper for t_restaurant table.
 */
@Mapper
public interface RestaurantMapper {

    @Select("SELECT * FROM t_restaurant WHERE restaurant_id = #{restaurantId}")
    Restaurant selectById(@Param("restaurantId") String restaurantId);

    @Select("<script>"
            + "SELECT * FROM t_restaurant WHERE 1=1"
            + "<if test='cuisine != null and cuisine != \"\"'> AND cuisine_type = #{cuisine}</if>"
            + "<if test='city != null and city != \"\"'> AND city = #{city}</if>"
            + "<if test='district != null and district != \"\"'> AND district = #{district}</if>"
            + "<if test='keyword != null and keyword != \"\"'> AND name LIKE CONCAT('%', #{keyword}, '%')</if>"
            + "<if test='priceMin != null'> AND price_level &gt;= #{priceMin}</if>"
            + "<if test='priceMax != null'> AND price_level &lt;= #{priceMax}</if>"
            + "<if test='taste != null and taste != \"\"'> AND tags LIKE CONCAT('%', #{taste}, '%')</if>"
            + "<if test='sort != null and sort != \"\"'>"
            + "  <choose>"
            + "    <when test='sort == \"sales\"'>ORDER BY sales_count DESC</when>"
            + "    <when test='sort == \"rating\"'>ORDER BY avg_rating DESC</when>"
            + "    <when test='sort == \"distance\"'>ORDER BY avg_rating DESC, sales_count DESC</when>"
            + "    <otherwise>ORDER BY sort_order ASC</otherwise>"
            + "  </choose>"
            + "</if>"
            + "<if test='sort == null or sort == \"\"'>ORDER BY sort_order ASC</if>"
            + " LIMIT #{offset}, #{limit}"
            + "</script>")
    List<Restaurant> selectPage(@Param("cuisine") String cuisine,
                                @Param("city") String city,
                                @Param("district") String district,
                                @Param("keyword") String keyword,
                                @Param("priceMin") Integer priceMin,
                                @Param("priceMax") Integer priceMax,
                                @Param("taste") String taste,
                                @Param("sort") String sort,
                                @Param("offset") int offset,
                                @Param("limit") int limit);

    @Select("<script>"
            + "SELECT COUNT(*) FROM t_restaurant WHERE 1=1"
            + "<if test='cuisine != null and cuisine != \"\"'> AND cuisine_type = #{cuisine}</if>"
            + "<if test='city != null and city != \"\"'> AND city = #{city}</if>"
            + "<if test='district != null and district != \"\"'> AND district = #{district}</if>"
            + "<if test='keyword != null and keyword != \"\"'> AND name LIKE CONCAT('%', #{keyword}, '%')</if>"
            + "<if test='priceMin != null'> AND price_level &gt;= #{priceMin}</if>"
            + "<if test='priceMax != null'> AND price_level &lt;= #{priceMax}</if>"
            + "<if test='taste != null and taste != \"\"'> AND tags LIKE CONCAT('%', #{taste}, '%')</if>"
            + "</script>")
    long countByFilters(@Param("cuisine") String cuisine,
                        @Param("city") String city,
                        @Param("district") String district,
                        @Param("keyword") String keyword,
                        @Param("priceMin") Integer priceMin,
                        @Param("priceMax") Integer priceMax,
                        @Param("taste") String taste);

    @Select("<script>"
            + "SELECT * FROM t_restaurant WHERE is_open = 1"
            + "<if test='city != null and city != \"\"'> AND city = #{city}</if>"
            + " ORDER BY avg_rating DESC LIMIT #{limit}"
            + "</script>")
    List<Restaurant> selectRecommendations(@Param("city") String city, @Param("limit") int limit);

    @Select("SELECT DISTINCT name FROM t_restaurant WHERE name LIKE CONCAT(#{keyword}, '%') LIMIT 10")
    List<String> selectSuggestions(@Param("keyword") String keyword);

    @Update("UPDATE t_restaurant SET is_open = #{isOpen} WHERE restaurant_id = #{restaurantId}")
    int updateOpenStatus(@Param("restaurantId") String restaurantId, @Param("isOpen") Boolean isOpen);

    @Select("SELECT cuisine_type AS cuisine_type, COUNT(*) AS restaurant_count " +
            "FROM t_restaurant " +
            "WHERE cuisine_type IS NOT NULL AND cuisine_type != '' AND is_open = 1 " +
            "GROUP BY cuisine_type " +
            "ORDER BY restaurant_count DESC " +
            "LIMIT #{limit}")
    List<Map<String, Object>> selectCuisineTypes(@Param("limit") int limit);

    @Select("SELECT DISTINCT district FROM t_restaurant " +
            "WHERE district IS NOT NULL AND district != '' AND is_open = 1 " +
            "ORDER BY district")
    List<String> selectDistricts();
}
