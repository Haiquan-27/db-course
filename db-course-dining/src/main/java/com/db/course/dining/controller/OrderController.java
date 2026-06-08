package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.common.dto.OrderRequest;
import com.db.course.common.dto.PageResult;
import com.db.course.dining.service.OrderService;
import com.db.course.dining.service.impl.UserServiceImpl;
import com.db.course.dining.vo.OrderDetailVO;
import com.db.course.dining.vo.OrderResultVO;
import com.db.course.dining.vo.OrderVO;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.Collections;
import java.util.Map;

/**
 * Order API controller.
 */
@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;
    private final UserServiceImpl userService;

    @PostMapping
    public ApiResponse<OrderResultVO> createOrder(
            @Valid @RequestBody OrderRequest request,
            @RequestHeader(value = "Authorization", required = false) String authHeader) {
        String userId = resolveUserId(authHeader);
        OrderResultVO result = orderService.createOrder(userId, request);
        return ApiResponse.ok(result);
    }

    @GetMapping("/{id}")
    public ApiResponse<OrderDetailVO> getOrder(@PathVariable String id) {
        OrderDetailVO detail = orderService.getOrderDetail(id);
        if (detail == null) {
            return ApiResponse.fail("Order not found");
        }
        return ApiResponse.ok(detail);
    }

    @GetMapping("/user/current")
    public ApiResponse<PageResult<OrderVO>> getUserOrders(
            @RequestParam(required = false, defaultValue = "1") int page,
            @RequestParam(required = false, defaultValue = "20") int size,
            @RequestParam(required = false) String status,
            @RequestHeader("Authorization") String authHeader) {
        String userId = resolveUserId(authHeader);
        if (userId == null) {
            return ApiResponse.fail("Unauthorized");
        }
        PageResult<OrderVO> result = orderService.getUserOrders(userId, status, page, size);
        return ApiResponse.ok(result);
    }

    @PutMapping("/{id}/cancel")
    public ApiResponse<Map<String, String>> cancelOrder(
            @PathVariable String id,
            @RequestHeader("Authorization") String authHeader) {
        String userId = resolveUserId(authHeader);
        if (userId == null) {
            return ApiResponse.fail("Unauthorized");
        }
        orderService.cancelOrder(id, userId);
        return ApiResponse.ok(Collections.singletonMap("status", "cancelled"));
    }

    private String resolveUserId(String authHeader) {
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            return "anonymous";
        }
        String token = authHeader.substring(7);
        String userId = userService.validateToken(token);
        return userId != null ? userId : "anonymous";
    }
}
