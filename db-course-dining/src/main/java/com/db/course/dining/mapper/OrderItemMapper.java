package com.db.course.dining.mapper;

import com.db.course.common.entity.OrderItem;
import org.apache.ibatis.annotations.*;

import java.util.List;

/**
 * MyBatis mapper for t_order_item table.
 */
@Mapper
public interface OrderItemMapper {

    @Select("SELECT * FROM t_order_item WHERE order_id = #{orderId}")
    List<OrderItem> selectByOrderId(@Param("orderId") String orderId);

    @Insert("<script>"
            + "INSERT INTO t_order_item (item_id, order_id, dish_id, dish_name, sku_id, spec_desc, quantity, unit_price) VALUES "
            + "<foreach collection='items' item='item' separator=','>"
            + "(#{item.itemId}, #{item.orderId}, #{item.dishId}, #{item.dishName}, "
            + "#{item.skuId}, #{item.specDesc}, #{item.quantity}, #{item.unitPrice})"
            + "</foreach>"
            + "</script>")
    int batchInsert(@Param("items") List<OrderItem> items);
}
