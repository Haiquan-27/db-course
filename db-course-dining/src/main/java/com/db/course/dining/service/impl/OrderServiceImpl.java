package com.db.course.dining.service.impl;

import com.db.course.common.dto.OrderItemRequest;
import com.db.course.common.dto.OrderRequest;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.MenuItem;
import com.db.course.common.entity.MenuSku;
import com.db.course.common.entity.Order;
import com.db.course.common.entity.OrderItem;
import com.db.course.common.entity.SnowflakeIdGenerator;
import com.db.course.dining.mapper.MenuItemMapper;
import com.db.course.dining.mapper.MenuSkuMapper;
import com.db.course.dining.mapper.OrderItemMapper;
import com.db.course.dining.mapper.OrderMapper;
import com.db.course.dining.mapper.RestaurantMapper;
import com.db.course.dining.service.OrderService;
import com.db.course.dining.vo.OrderDetailVO;
import com.db.course.dining.vo.OrderResultVO;
import com.db.course.dining.vo.OrderVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Order service implementation with real MyBatis queries.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderServiceImpl implements OrderService {

    private final OrderMapper orderMapper;
    private final OrderItemMapper orderItemMapper;
    private final MenuItemMapper menuItemMapper;
    private final MenuSkuMapper menuSkuMapper;
    private final RestaurantMapper restaurantMapper;
    private final SnowflakeIdGenerator snowflakeIdGenerator;

    @Override
    @Transactional
    public OrderResultVO createOrder(String userId, OrderRequest request) {
        // Generate snowflake order ID
        String orderId = snowflakeIdGenerator.nextIdStr("o_");
        LocalDateTime now = LocalDateTime.now();

        // Calculate totals from items
        BigDecimal totalAmount = BigDecimal.ZERO;
        List<OrderItem> orderItems = new ArrayList<>();

        for (OrderItemRequest itemReq : request.getItems()) {
            MenuItem menuItem = menuItemMapper.selectById(itemReq.getDishId());
            if (menuItem == null || Boolean.FALSE.equals(menuItem.getIsAvailable())) {
                throw new IllegalArgumentException("Dish not available: " + itemReq.getDishId());
            }

            BigDecimal unitPrice = menuItem.getPrice();

            // Apply SKU price delta
            if (itemReq.getSkuId() != null && !itemReq.getSkuId().isEmpty()) {
                MenuSku sku = menuSkuMapper.selectById(itemReq.getSkuId());
                if (sku != null && sku.getPriceDelta() != null) {
                    unitPrice = unitPrice.add(sku.getPriceDelta());
                }
            }

            BigDecimal lineTotal = unitPrice.multiply(BigDecimal.valueOf(itemReq.getQuantity()));
            totalAmount = totalAmount.add(lineTotal);

            OrderItem orderItem = new OrderItem();
            orderItem.setItemId(snowflakeIdGenerator.nextIdStr("oi_"));
            orderItem.setOrderId(orderId);
            orderItem.setDishId(itemReq.getDishId());
            orderItem.setDishName(menuItem.getName());
            orderItem.setSkuId(itemReq.getSkuId());
            orderItem.setQuantity(itemReq.getQuantity());
            orderItem.setUnitPrice(unitPrice);

            // Get spec description if SKU selected
            if (itemReq.getSkuId() != null && !itemReq.getSkuId().isEmpty()) {
                MenuSku sku = menuSkuMapper.selectById(itemReq.getSkuId());
                if (sku != null) {
                    orderItem.setSpecDesc(sku.getSpecName());
                }
            }

            orderItems.add(orderItem);
        }

        // Build order entity
        Order order = new Order();
        order.setOrderId(orderId);
        order.setUserId(userId);
        order.setDeviceId(request.getDeviceId());
        order.setRestaurantId(request.getRestaurantId());
        order.setTotalAmount(totalAmount);
        order.setDiscountAmount(BigDecimal.ZERO);
        order.setActualAmount(totalAmount);
        order.setStatus("pending");
        order.setRemark(request.getRemark());
        order.setCreateTime(now);

        // Insert
        orderMapper.insert(order);
        if (!orderItems.isEmpty()) {
            orderItemMapper.batchInsert(orderItems);
        }

        log.info("Order created: orderId={}, userId={}, amount={}", orderId, userId, totalAmount);

        OrderResultVO result = new OrderResultVO();
        result.setOrderId(orderId);
        result.setActualAmount(totalAmount);
        result.setCreateTime(now);
        return result;
    }

    @Override
    public OrderDetailVO getOrderDetail(String orderId) {
        Order order = orderMapper.selectById(orderId);
        if (order == null) {
            return null;
        }
        return buildOrderDetailVO(order);
    }

    @Override
    public PageResult<OrderVO> getUserOrders(String userId, String status, int page, int size) {
        int offset = (page - 1) * size;
        long total = orderMapper.countByUserId(userId, status);
        if (total == 0) {
            return PageResult.empty();
        }
        List<Order> orders = orderMapper.selectByUserId(userId, status, offset, size);
        List<OrderVO> list = orders.stream().map(this::toOrderVO).collect(Collectors.toList());
        return PageResult.of(total, list);
    }

    @Override
    @Transactional
    public void cancelOrder(String orderId, String userId) {
        Order order = orderMapper.selectById(orderId);
        if (order == null) {
            throw new IllegalArgumentException("Order not found: " + orderId);
        }
        if (!order.getUserId().equals(userId)) {
            throw new IllegalArgumentException("Order does not belong to user: " + userId);
        }
        if (!"pending".equals(order.getStatus()) && !"paid".equals(order.getStatus())) {
            throw new IllegalStateException("Order cannot be cancelled in status: " + order.getStatus());
        }
        orderMapper.updateStatus(orderId, "cancelled");
        log.info("Order cancelled: orderId={}", orderId);
    }

    private OrderDetailVO buildOrderDetailVO(Order order) {
        OrderDetailVO vo = new OrderDetailVO();
        vo.setOrderId(order.getOrderId());
        vo.setUserId(order.getUserId());
        vo.setRestaurantId(order.getRestaurantId());

        // Get restaurant name
        var restaurant = restaurantMapper.selectById(order.getRestaurantId());
        vo.setRestaurantName(restaurant != null ? restaurant.getName() : null);

        vo.setTotalAmount(order.getTotalAmount());
        vo.setDiscountAmount(order.getDiscountAmount());
        vo.setActualAmount(order.getActualAmount());
        vo.setStatus(order.getStatus());
        vo.setRemark(order.getRemark());
        vo.setCreateTime(order.getCreateTime());
        vo.setPayTime(order.getPayTime());
        vo.setCompleteTime(order.getCompleteTime());

        // Get order items
        List<OrderItem> items = orderItemMapper.selectByOrderId(order.getOrderId());
        List<OrderDetailVO.OrderItemVO> itemVOs = items.stream()
                .map(item -> new OrderDetailVO.OrderItemVO(
                        item.getDishId(), item.getDishName(), item.getSkuId(),
                        item.getSpecDesc(), item.getQuantity(), item.getUnitPrice()))
                .collect(Collectors.toList());
        vo.setItems(itemVOs);
        return vo;
    }

    private OrderVO toOrderVO(Order order) {
        OrderVO vo = new OrderVO();
        vo.setOrderId(order.getOrderId());
        vo.setRestaurantId(order.getRestaurantId());

        var restaurant = restaurantMapper.selectById(order.getRestaurantId());
        vo.setRestaurantName(restaurant != null ? restaurant.getName() : null);

        vo.setTotalAmount(order.getTotalAmount());
        vo.setActualAmount(order.getActualAmount());
        vo.setStatus(order.getStatus());

        // Count items
        List<OrderItem> items = orderItemMapper.selectByOrderId(order.getOrderId());
        vo.setItemCount(items.size());

        vo.setCreateTime(order.getCreateTime());
        return vo;
    }
}
