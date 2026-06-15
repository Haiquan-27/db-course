package com.db.course.dining.service;

import com.db.course.common.dto.OrderRequest;
import com.db.course.common.dto.PageResult;
import com.db.course.dining.vo.OrderDetailVO;
import com.db.course.dining.vo.OrderResultVO;
import com.db.course.dining.vo.OrderVO;

import java.util.Map;

/**
 * Service interface for order operations.
 */
public interface OrderService {

    /**
     * Create a new order.
     */
    OrderResultVO createOrder(String userId, OrderRequest request);

    /**
     * Get order detail with items.
     */
    OrderDetailVO getOrderDetail(String orderId);

    /**
     * Get user's orders with pagination.
     */
    PageResult<OrderVO> getUserOrders(String userId, String status, int page, int size);

    /**
     * Cancel an order.
     */
    void cancelOrder(String orderId, String userId);

    /**
     * Pay for a pending order.
     */
    Map<String, Object> payOrder(String orderId, String userId, String payMethod);

    /**
     * Advance order status (cooking, delivering, completed).
     */
    void advanceStatus(String orderId, String status);

    /**
     * Refund an order.
     */
    Map<String, Object> refundOrder(String orderId, String userId, String reason);
}
