package com.db.course.dining.mapper;

import com.db.course.common.entity.Order;
import org.apache.ibatis.annotations.*;

import java.util.List;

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
}
