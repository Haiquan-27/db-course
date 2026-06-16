package com.db.course.dining.mapper;

import com.db.course.common.entity.Order;
import org.apache.ibatis.annotations.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * MyBatis mapper for t_order table.
 */
@Mapper
public interface OrderMapper {

    @Select("SELECT * FROM t_order WHERE order_id = #{orderId}")
    Order selectById(@Param("orderId") String orderId);

    @Select("<script>"
            + "SELECT * FROM t_order WHERE user_id = #{userId}"
            + "<if test='status != null and status != \"\"'> AND status = #{status}</if>"
            + "ORDER BY create_time DESC LIMIT #{offset}, #{limit}"
            + "</script>")
    List<Order> selectByUserId(@Param("userId") String userId,
                                @Param("status") String status,
                                @Param("offset") int offset,
                                @Param("limit") int limit);

    @Select("<script>"
            + "SELECT COUNT(*) FROM t_order WHERE user_id = #{userId}"
            + "<if test='status != null and status != \"\"'> AND status = #{status}</if>"
            + "</script>")
    long countByUserId(@Param("userId") String userId, @Param("status") String status);

    @Insert("INSERT INTO t_order (order_id, user_id, device_id, restaurant_id, total_amount, "
            + "discount_amount, actual_amount, status, remark, create_time, pay_time, complete_time) "
            + "VALUES (#{orderId}, #{userId}, #{deviceId}, #{restaurantId}, #{totalAmount}, "
            + "#{discountAmount}, #{actualAmount}, #{status}, #{remark}, #{createTime}, #{payTime}, #{completeTime})")
    int insert(Order order);

    @Update("UPDATE t_order SET status = #{status} WHERE order_id = #{orderId}")
    int updateStatus(@Param("orderId") String orderId, @Param("status") String status);

    @Update("UPDATE t_order SET status = #{status}, pay_time = #{payTime}, remark = #{remark} WHERE order_id = #{orderId}")
    int updatePayInfo(@Param("orderId") String orderId, @Param("status") String status, @Param("payTime") java.time.LocalDateTime payTime, @Param("remark") String remark);

    @Update("UPDATE t_order SET status = #{status}, complete_time = #{completeTime} WHERE order_id = #{orderId}")
    int updateStatusWithCompleteTime(@Param("orderId") String orderId, @Param("status") String status, @Param("completeTime") java.time.LocalDateTime completeTime);

    @Select("SELECT COALESCE(SUM(actual_amount), 0) FROM t_order WHERE user_id = #{userId}")
    BigDecimal sumActualAmountByUserId(@Param("userId") String userId);

    /**
     * Single-pass aggregation for user behavior stats: total order count,
     * total spend, and per-status counts in one query.
     * Returns one row with columns: total_orders, total_spend, status_pending, ...
     */
    @Select("SELECT "
            + "  COUNT(*) AS total_orders, "
            + "  COALESCE(SUM(actual_amount), 0) AS total_spend, "
            + "  SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS status_pending, "
            + "  SUM(CASE WHEN status = 'paid' THEN 1 ELSE 0 END) AS status_paid, "
            + "  SUM(CASE WHEN status = 'cooking' THEN 1 ELSE 0 END) AS status_cooking, "
            + "  SUM(CASE WHEN status = 'delivering' THEN 1 ELSE 0 END) AS status_delivering, "
            + "  SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS status_completed, "
            + "  SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS status_cancelled, "
            + "  SUM(CASE WHEN status = 'refunded' THEN 1 ELSE 0 END) AS status_refunded "
            + "FROM t_order WHERE user_id = #{userId}")
    Map<String, Object> aggregateUserOrderStats(@Param("userId") String userId);
}
