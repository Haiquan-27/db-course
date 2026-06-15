# Mock Payment Feature Design

## Goal

Complete the order flow in the dining platform by adding a mock payment system. Currently orders are created in `pending` status with no way to pay. This feature adds payment UI, API, auto-progressing order states, refunds, and data generator support — giving students a realistic end-to-end order lifecycle.

## Approach

Minimal schema, modal-based payment, frontend-driven auto-progress. No new tables, no real payment integration. Keeps the codebase simple for a teaching project.

## Status Flow

```
pending → paid → cooking → delivering → completed
pending/paid/cooking/delivering → cancelled  (already exists)
paid/cooking/delivering → refunded           (new)
```

## Backend Changes

### 1. New Endpoint: `POST /api/v1/orders/{id}/pay`

- Request body: `{ "payMethod": "alipay" | "wechat" }`
- Validates: order exists, belongs to current user, status is `pending`
- Simulates 2s processing delay
- Updates order: `status = "paid"`, `payTime = LocalDateTime.now()`
- Appends `[payMethod:alipay]` to `remark` field (avoids schema change)
- Returns `{ "orderId", "status": "paid", "payTime" }`

### 2. New Endpoint: `PUT /api/v1/orders/{id}/status`

- Request body: `{ "status": "cooking" | "delivering" | "completed" }`
- Validates: status transition is sequential (paid→cooking→delivering→completed)
- Updates order status
- When `completed`: sets `completeTime`

### 3. New Endpoint: `POST /api/v1/orders/{id}/refund`

- Request body: `{ "reason": "..." }` (optional)
- Validates: order status is `paid`, `cooking`, or `delivering`
- Sets `status = "refunded"`
- Appends refund reason to `remark` if provided
- Returns `{ "orderId", "status": "refunded" }`

### 4. Entity Changes

- `Order.java`: add `completeTime` (LocalDateTime, nullable)
- `OrderDetailVO.java`: add `completeTime` field
- `OrderMapper.java`: add `completeTime` to insert/update
- `schema.sql`: add `complete_time DATETIME` column to `t_order`

### 5. Cancel Endpoint Update

- Extend existing `PUT /{id}/cancel` to also allow cancelling from `cooking` and `delivering` states (currently only `pending` and `paid`)

## Frontend Changes

### 6. Payment Modal on OrderDetail.vue

When `order.status === 'pending'`:
- Show "立即支付" (Pay Now) button in place of cancel button
- Clicking opens modal overlay with:
  - Order amount display (actualAmount)
  - Payment method selector: 支付宝 / 微信支付 (radio cards with icons)
  - 15-minute countdown timer
  - "确认支付" (Confirm Pay) button
  - Processing animation (1.5s progress bar + 0.5s success state)
- On success: close modal, refresh order, start auto-progress timers

### 7. Auto-Progress Timers

After payment succeeds, chain of `setTimeout` calls:
- 3s → `PUT /orders/{id}/status { "status": "cooking" }`
- +5s → `delivering`
- +8s → `completed`
- Each transition updates the timeline and status badge in real time
- On page re-entry, check current status and resume timers if appropriate

### 8. Refund Button

When `status in ['paid', 'cooking', 'delivering']`:
- Show "申请退款" (Request Refund) button
- Simple confirmation dialog
- Calls `POST /orders/{id}/refund`
- Status transitions to `refunded`

### 9. Status Display Updates

- Add `refunded` and `completed` to status maps in `OrderHistory.vue` and `OrderDetail.vue`
- Timeline: add step for "退款成功" visible when status is `refunded`
- Status badges/colors for new states

### 10. API Module

- `src/api/order.js`: add `payOrder(id, { payMethod })`, `updateOrderStatus(id, { status })`, `refundOrder(id, { reason })`

## Data Generator Changes

### 11. Payment & Refund in User Journeys

In `scripts/data-generator/`:
- After order creation event, add `pay_order` step: call `POST /orders/{id}/pay` with random `payMethod`
- ~70% of created orders get paid (simulating abandoned carts)
- ~10% of paid orders trigger refund: call `POST /orders/{id}/refund` 5-30s after payment
- For non-refunded paid orders, advance status chain with delays (3s→cooking, 5s→delivering, 8s→completed)

### 12. TrackEvent Additions

In `db-course-common`:
- Add event types `pay` and `refund` to the track event system
- `pay` event properties: `orderId`, `payMethod`, `amount`
- `refund` event properties: `orderId`, `reason`

## Files to Modify

**Backend (new):**
- `OrderController.java` — add pay, status, refund endpoints
- `OrderService.java` / `OrderServiceImpl.java` — add pay, advanceStatus, refund methods

**Backend (modify):**
- `Order.java` — add `completeTime`
- `OrderDetailVO.java` — add `completeTime`
- `OrderMapper.java` — update for `completeTime`
- `schema.sql` — add `complete_time` column
- `TrackEvent.java` — add `pay`, `refund` event types

**Frontend (modify):**
- `OrderDetail.vue` — payment modal, auto-progress, refund button, status display
- `OrderHistory.vue` — add refunded/completed to status map
- `src/api/order.js` — add payOrder, updateOrderStatus, refundOrder

**Data Generator (modify):**
- Journey simulation logic — add payment, refund, status progression steps
