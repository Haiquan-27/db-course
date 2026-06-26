# Mock Payment Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add mock payment, order state progression, and refund to complete the dining platform order flow end-to-end.

**Architecture:** Backend-first approach — add pay/status/refund endpoints to OrderController + OrderService, then build the frontend payment modal on OrderDetail.vue, then update the data generator to simulate payment and refund events.

**Tech Stack:** Java 17 / Spring Boot 3.2 / MyBatis (backend), Vue 3 + Element Plus (frontend), Node.js (data generator)

---

### Task 1: Add `completeTime` to Order entity and schema

**Files:**
- Modify: `db-course-common/src/main/java/com/db/course/common/entity/Order.java`
- Modify: `db-course-dining/src/test/resources/schema.sql`

- [ ] **Step 1: Add `completeTime` field to `Order.java`**

Add after the `payTime` field (line 50):

```java
@JsonProperty("complete_time")
@JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
private LocalDateTime completeTime;
```

- [ ] **Step 2: Add `complete_time` column to `schema.sql`**

In `db-course-dining/src/test/resources/schema.sql`, change the `t_order` table definition. Replace the existing `pay_time DATETIME` line with:

```sql
    pay_time DATETIME,
    complete_time DATETIME
```

- [ ] **Step 3: Verify compilation**

Run: `cd /home/xmg333/db-course && mvn compile -pl db-course-common,db-course-dining -DskipTests -q`
Expected: BUILD SUCCESS

- [ ] **Step 4: Commit**

```bash
git add db-course-common/src/main/java/com/db/course/common/entity/Order.java db-course-dining/src/test/resources/schema.sql
git commit -m "feat(order): add completeTime field to Order entity and schema"
```

---

### Task 2: Update OrderMapper for `completeTime` and new update methods

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/mapper/OrderMapper.java`

- [ ] **Step 1: Update `insert` to include `complete_time`**

Replace the `@Insert` annotation on the `insert` method (lines 33-36) with:

```java
@Insert("INSERT INTO t_order (order_id, user_id, device_id, restaurant_id, total_amount, "
        + "discount_amount, actual_amount, status, remark, create_time, pay_time, complete_time) "
        + "VALUES (#{orderId}, #{userId}, #{deviceId}, #{restaurantId}, #{totalAmount}, "
        + "#{discountAmount}, #{actualAmount}, #{status}, #{remark}, #{createTime}, #{payTime}, #{completeTime})")
int insert(Order order);
```

- [ ] **Step 2: Add `updatePayInfo` method**

Add after the `updateStatus` method (after line 40):

```java
@Update("UPDATE t_order SET status = #{status}, pay_time = #{payTime}, remark = #{remark} WHERE order_id = #{orderId}")
int updatePayInfo(@Param("orderId") String orderId, @Param("status") String status, @Param("payTime") java.time.LocalDateTime payTime, @Param("remark") String remark);

@Update("UPDATE t_order SET status = #{status}, complete_time = #{completeTime} WHERE order_id = #{orderId}")
int updateStatusWithCompleteTime(@Param("orderId") String orderId, @Param("status") String status, @Param("completeTime") java.time.LocalDateTime completeTime);
```

- [ ] **Step 3: Verify compilation**

Run: `cd /home/xmg333/db-course && mvn compile -pl db-course-dining -DskipTests -q`
Expected: BUILD SUCCESS

- [ ] **Step 4: Commit**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/mapper/OrderMapper.java
git commit -m "feat(order): add completeTime to insert and new update methods in OrderMapper"
```

---

### Task 3: Add `completeTime` to OrderDetailVO and update OrderServiceImpl

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/vo/OrderDetailVO.java`
- Modify: `db-course-dining/src/main/java/com/db/course/dining/service/impl/OrderServiceImpl.java`

- [ ] **Step 1: Add `completeTime` to `OrderDetailVO.java`**

Add after `payTime` field (after line 49):

```java
@JsonProperty("complete_time")
private LocalDateTime completeTime;
```

- [ ] **Step 2: Update `buildOrderDetailVO` in `OrderServiceImpl.java`**

Add after the line `vo.setPayTime(order.getPayTime());` (line 178):

```java
vo.setCompleteTime(order.getCompleteTime());
```

- [ ] **Step 3: Verify compilation**

Run: `cd /home/xmg333/db-course && mvn compile -pl db-course-dining -DskipTests -q`
Expected: BUILD SUCCESS

- [ ] **Step 4: Commit**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/vo/OrderDetailVO.java db-course-dining/src/main/java/com/db/course/dining/service/impl/OrderServiceImpl.java
git commit -m "feat(order): add completeTime to OrderDetailVO and wire it in service"
```

---

### Task 4: Add pay, advanceStatus, and refund methods to OrderService interface

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/service/OrderService.java`

- [ ] **Step 1: Add three new method signatures**

Add after the `cancelOrder` method signature (after line 33):

```java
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
```

Add the import at the top:

```java
import java.util.Map;
```

- [ ] **Step 2: Verify compilation**

Run: `cd /home/xmg333/db-course && mvn compile -pl db-course-dining -DskipTests -q`
Expected: BUILD SUCCESS (OrderServiceImpl won't compile yet — that's OK, we'll fix it in Task 5)

Note: This step will fail because OrderServiceImpl needs to implement the new methods. We'll fix that in Task 5. If you prefer to combine with Task 5, skip this verification.

- [ ] **Step 3: Commit**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/service/OrderService.java
git commit -m "feat(order): add payOrder, advanceStatus, refundOrder to OrderService interface"
```

---

### Task 5: Implement pay, advanceStatus, refund in OrderServiceImpl

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/service/impl/OrderServiceImpl.java`

- [ ] **Step 1: Add imports**

Add these imports at the top of the file:

```java
import java.util.Collections;
import java.util.Map;
```

- [ ] **Step 2: Implement `payOrder`**

Add after the `cancelOrder` method (after line 159):

```java
private static final java.util.Set<String> VALID_PAY_METHODS = java.util.Set.of("alipay", "wechat");
private static final java.util.Map<String, String> NEXT_STATUS = java.util.Map.of(
        "paid", "cooking",
        "cooking", "delivering",
        "delivering", "completed"
);

@Override
@Transactional
public Map<String, Object> payOrder(String orderId, String userId, String payMethod) {
    if (payMethod == null || !VALID_PAY_METHODS.contains(payMethod)) {
        throw new IllegalArgumentException("Invalid pay method: " + payMethod);
    }
    Order order = orderMapper.selectById(orderId);
    if (order == null) {
        throw new IllegalArgumentException("Order not found: " + orderId);
    }
    if (!order.getUserId().equals(userId)) {
        throw new IllegalArgumentException("Order does not belong to user: " + userId);
    }
    if (!"pending".equals(order.getStatus())) {
        throw new IllegalStateException("Order cannot be paid in status: " + order.getStatus());
    }

    // Simulate payment processing delay
    try {
        Thread.sleep(2000);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }

    LocalDateTime now = LocalDateTime.now();
    String updatedRemark = (order.getRemark() != null ? order.getRemark() : "") + " [payMethod:" + payMethod + "]";
    orderMapper.updatePayInfo(orderId, "paid", now, updatedRemark);

    log.info("Order paid: orderId={}, payMethod={}", orderId, payMethod);

    return Map.of(
            "orderId", orderId,
            "status", "paid",
            "payTime", now.toString()
    );
}

@Override
@Transactional
public void advanceStatus(String orderId, String status) {
    if (!NEXT_STATUS.containsValue(status)) {
        throw new IllegalArgumentException("Invalid target status: " + status);
    }
    Order order = orderMapper.selectById(orderId);
    if (order == null) {
        throw new IllegalArgumentException("Order not found: " + orderId);
    }
    String expectedCurrent = NEXT_STATUS.entrySet().stream()
            .filter(e -> e.getValue().equals(status))
            .map(java.util.Map.Entry::getKey)
            .findFirst()
            .orElse(null);
    if (!expectedCurrent.equals(order.getStatus())) {
        throw new IllegalStateException("Cannot advance to " + status + " from status: " + order.getStatus());
    }
    if ("completed".equals(status)) {
        orderMapper.updateStatusWithCompleteTime(orderId, status, LocalDateTime.now());
    } else {
        orderMapper.updateStatus(orderId, status);
    }
    log.info("Order status advanced: orderId={}, newStatus={}", orderId, status);
}

@Override
@Transactional
public Map<String, Object> refundOrder(String orderId, String userId, String reason) {
    Order order = orderMapper.selectById(orderId);
    if (order == null) {
        throw new IllegalArgumentException("Order not found: " + orderId);
    }
    if (!order.getUserId().equals(userId)) {
        throw new IllegalArgumentException("Order does not belong to user: " + userId);
    }
    if (!java.util.Set.of("paid", "cooking", "delivering").contains(order.getStatus())) {
        throw new IllegalStateException("Order cannot be refunded in status: " + order.getStatus());
    }
    String updatedRemark = order.getRemark() != null ? order.getRemark() : "";
    if (reason != null && !reason.isBlank()) {
        updatedRemark += " [refund:" + reason + "]";
    }
    orderMapper.updatePayInfo(orderId, "refunded", order.getPayTime(), updatedRemark);
    log.info("Order refunded: orderId={}, reason={}", orderId, reason);

    return Map.of(
            "orderId", orderId,
            "status", "refunded"
    );
}
```

- [ ] **Step 3: Update `cancelOrder` to allow cancel from `cooking` and `delivering`**

In the `cancelOrder` method, change line 155 from:

```java
if (!"pending".equals(order.getStatus()) && !"paid".equals(order.getStatus())) {
```

to:

```java
if (!java.util.Set.of("pending", "paid", "cooking", "delivering").contains(order.getStatus())) {
```

- [ ] **Step 4: Verify compilation**

Run: `cd /home/xmg333/db-course && mvn compile -pl db-course-dining -DskipTests -q`
Expected: BUILD SUCCESS

- [ ] **Step 5: Commit**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/service/impl/OrderServiceImpl.java
git commit -m "feat(order): implement payOrder, advanceStatus, refundOrder in OrderServiceImpl"
```

---

### Task 6: Add pay, status, and refund endpoints to OrderController

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/controller/OrderController.java`

- [ ] **Step 1: Add new endpoint methods**

Add after the `cancelOrder` method (after line 71), before the `resolveUserId` method:

```java
@PostMapping("/{id}/pay")
public ApiResponse<Map<String, Object>> payOrder(
        @PathVariable String id,
        @RequestBody Map<String, String> body,
        @RequestHeader("Authorization") String authHeader) {
    String userId = resolveUserId(authHeader);
    if (userId == null || "anonymous".equals(userId)) {
        return ApiResponse.fail("Unauthorized");
    }
    String payMethod = body.get("payMethod");
    try {
        Map<String, Object> result = orderService.payOrder(id, userId, payMethod);
        return ApiResponse.ok(result);
    } catch (IllegalArgumentException | IllegalStateException e) {
        return ApiResponse.fail(e.getMessage());
    }
}

@PutMapping("/{id}/status")
public ApiResponse<Map<String, String>> advanceStatus(
        @PathVariable String id,
        @RequestBody Map<String, String> body) {
    String status = body.get("status");
    try {
        orderService.advanceStatus(id, status);
        return ApiResponse.ok(Collections.singletonMap("status", status));
    } catch (IllegalArgumentException | IllegalStateException e) {
        return ApiResponse.fail(e.getMessage());
    }
}

@PostMapping("/{id}/refund")
public ApiResponse<Map<String, Object>> refundOrder(
        @PathVariable String id,
        @RequestBody(required = false) Map<String, String> body,
        @RequestHeader("Authorization") String authHeader) {
    String userId = resolveUserId(authHeader);
    if (userId == null || "anonymous".equals(userId)) {
        return ApiResponse.fail("Unauthorized");
    }
    String reason = body != null ? body.get("reason") : null;
    try {
        Map<String, Object> result = orderService.refundOrder(id, userId, reason);
        return ApiResponse.ok(result);
    } catch (IllegalArgumentException | IllegalStateException e) {
        return ApiResponse.fail(e.getMessage());
    }
}
```

- [ ] **Step 2: Verify compilation**

Run: `cd /home/xmg333/db-course && mvn compile -pl db-course-dining -DskipTests -q`
Expected: BUILD SUCCESS

- [ ] **Step 3: Commit**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/controller/OrderController.java
git commit -m "feat(order): add pay, status advance, and refund endpoints to OrderController"
```

---

### Task 7: Add payment and refund event types to TrackEvent

**Files:**
- Modify: `db-course-common/src/main/java/com/db/course/common/entity/TrackEvent.java`

No structural changes needed — `TrackEvent.eventType` is already a `String` field, so `pay` and `refund` can be used as event type values without code changes. The frontend SDK and data generator just need to emit these event types.

This task is informational — no code change needed. Skip to Task 8.

---

### Task 8: Add API functions to frontend `order.js`

**Files:**
- Modify: `db-course-dining-frontend/src/api/order.js`

- [ ] **Step 1: Add three new API functions**

Add after the existing `cancelOrder` function (after line 29):

```javascript
/**
 * 支付订单
 */
export function payOrder(id, data) {
  return request.post(`/orders/${id}/pay`, data)
}

/**
 * 更新订单状态（制作中/配送中/已完成）
 */
export function updateOrderStatus(id, data) {
  return request.put(`/orders/${id}/status`, data)
}

/**
 * 申请退款
 */
export function refundOrder(id, data) {
  return request.post(`/orders/${id}/refund`, data)
}
```

- [ ] **Step 2: Verify no syntax errors**

Run: `cd /home/xmg333/db-course/db-course-dining-frontend && npx eslint src/api/order.js 2>&1 || true`
Expected: No errors (or only pre-existing warnings)

- [ ] **Step 3: Commit**

```bash
git add db-course-dining-frontend/src/api/order.js
git commit -m "feat(frontend): add payOrder, updateOrderStatus, refundOrder API functions"
```

---

### Task 9: Build the payment modal component

**Files:**
- Create: `db-course-dining-frontend/src/components/PaymentModal.vue`

- [ ] **Step 1: Create PaymentModal.vue**

```vue
<template>
  <el-dialog
    v-model="visible"
    title="确认支付"
    width="420px"
    :close-on-click-modal="false"
    :close-on-press-escape="!paying"
    :show-close="!paying"
    @close="handleClose"
  >
    <div class="payment-modal">
      <!-- 金额 -->
      <div class="amount-section">
        <span class="amount-label">支付金额</span>
        <span class="amount-value">¥{{ amount }}</span>
      </div>

      <!-- 支付方式 -->
      <div class="pay-method-section" v-if="!paying && !paySuccess">
        <p class="section-title">选择支付方式</p>
        <div class="pay-methods">
          <div
            v-for="method in payMethods"
            :key="method.value"
            :class="['pay-method-card', { active: selectedMethod === method.value }]"
            @click="selectedMethod = method.value"
          >
            <span class="method-icon">{{ method.icon }}</span>
            <span class="method-name">{{ method.label }}</span>
            <el-icon v-if="selectedMethod === method.value" class="check-icon"><Check /></el-icon>
          </div>
        </div>
      </div>

      <!-- 倒计时 -->
      <div class="countdown-section" v-if="!paying && !paySuccess">
        <el-icon><Clock /></el-icon>
        <span>支付剩余时间 {{ countdownText }}</span>
      </div>

      <!-- 支付中动画 -->
      <div class="processing-section" v-if="paying">
        <el-icon class="processing-icon" :size="48"><Loading /></el-icon>
        <p class="processing-text">支付处理中...</p>
        <el-progress :percentage="payProgress" :show-text="false" :stroke-width="6" />
      </div>

      <!-- 支付成功 -->
      <div class="success-section" v-if="paySuccess">
        <el-icon class="success-icon" :size="48"><CircleCheckFilled /></el-icon>
        <p class="success-text">支付成功</p>
      </div>
    </div>

    <template #footer>
      <el-button v-if="!paying && !paySuccess" @click="handleClose">取消</el-button>
      <el-button
        v-if="!paying && !paySuccess"
        type="primary"
        :disabled="!selectedMethod"
        @click="handlePay"
      >
        确认支付
      </el-button>
      <el-button v-if="paySuccess" type="primary" @click="handleClose">完成</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { ref, computed, watch, onUnmounted } from 'vue'
import { Check, Clock, Loading, CircleCheckFilled } from '@element-plus/icons-vue'

const props = defineProps({
  modelValue: Boolean,
  amount: { type: [Number, String], default: '0.00' }
})

const emit = defineEmits(['update:modelValue', 'success'])

const visible = computed({
  get: () => props.modelValue,
  set: (val) => emit('update:modelValue', val)
})

const payMethods = [
  { value: 'alipay', label: '支付宝', icon: '💳' },
  { value: 'wechat', label: '微信支付', icon: '💚' }
]

const selectedMethod = ref('alipay')
const paying = ref(false)
const payProgress = ref(0)
const paySuccess = ref(false)
const countdown = ref(900) // 15 minutes in seconds
let countdownTimer = null

const countdownText = computed(() => {
  const m = Math.floor(countdown.value / 60)
  const s = countdown.value % 60
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
})

watch(visible, (val) => {
  if (val) {
    selectedMethod.value = 'alipay'
    paying.value = false
    payProgress.value = 0
    paySuccess.value = false
    countdown.value = 900
    startCountdown()
  } else {
    stopCountdown()
  }
})

function startCountdown() {
  stopCountdown()
  countdownTimer = setInterval(() => {
    if (countdown.value > 0) {
      countdown.value--
    } else {
      stopCountdown()
      handleClose()
    }
  }, 1000)
}

function stopCountdown() {
  if (countdownTimer) {
    clearInterval(countdownTimer)
    countdownTimer = null
  }
}

onUnmounted(() => {
  stopCountdown()
})

function handlePay() {
  paying.value = true
  payProgress.value = 0

  // Simulate progress
  const progressInterval = setInterval(() => {
    if (payProgress.value < 90) {
      payProgress.value += Math.random() * 20
      if (payProgress.value > 90) payProgress.value = 90
    }
  }, 200)

  // Emit after simulated delay (actual payment call is in parent)
  setTimeout(() => {
    clearInterval(progressInterval)
    payProgress.value = 100
    setTimeout(() => {
      paying.value = false
      paySuccess.value = true
      emit('success', selectedMethod.value)
    }, 500)
  }, 1500)
}

function handleClose() {
  if (paying.value) return
  visible.value = false
}
</script>

<style scoped>
.payment-modal {
  text-align: center;
}

.amount-section {
  padding: 20px 0;
  border-bottom: 1px solid #f0f0f0;
  margin-bottom: 20px;
}

.amount-label {
  display: block;
  font-size: 14px;
  color: #95a5a6;
  margin-bottom: 8px;
}

.amount-value {
  font-size: 36px;
  font-weight: 700;
  color: #e74c3c;
}

.section-title {
  font-size: 14px;
  color: #666;
  margin: 0 0 12px;
}

.pay-methods {
  display: flex;
  gap: 12px;
  justify-content: center;
}

.pay-method-card {
  flex: 1;
  padding: 16px 12px;
  border: 2px solid #e8e8e8;
  border-radius: 8px;
  cursor: pointer;
  transition: all 0.2s;
  position: relative;
}

.pay-method-card:hover {
  border-color: #409eff;
}

.pay-method-card.active {
  border-color: #409eff;
  background: #ecf5ff;
}

.method-icon {
  font-size: 28px;
  display: block;
  margin-bottom: 6px;
}

.method-name {
  font-size: 14px;
  color: #333;
}

.check-icon {
  position: absolute;
  top: 6px;
  right: 6px;
  color: #409eff;
}

.countdown-section {
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 6px;
  margin-top: 16px;
  font-size: 13px;
  color: #95a5a6;
}

.processing-section {
  padding: 30px 0;
}

.processing-icon {
  color: #409eff;
  animation: spin 1s linear infinite;
}

@keyframes spin {
  from { transform: rotate(0deg); }
  to { transform: rotate(360deg); }
}

.processing-text {
  margin: 12px 0 16px;
  font-size: 16px;
  color: #333;
}

.success-section {
  padding: 30px 0;
}

.success-icon {
  color: #67c23a;
}

.success-text {
  margin-top: 12px;
  font-size: 18px;
  font-weight: 600;
  color: #333;
}
</style>
```

- [ ] **Step 2: Commit**

```bash
git add db-course-dining-frontend/src/components/PaymentModal.vue
git commit -m "feat(frontend): add PaymentModal component with method selection, countdown, and animations"
```

---

### Task 10: Update OrderDetail.vue with payment modal, refund, auto-progress, and new statuses

**Files:**
- Modify: `db-course-dining-frontend/src/views/OrderDetail.vue`

This is the largest single change. It adds the payment modal integration, refund button, auto-progress timers, and updates status maps.

- [ ] **Step 1: Replace the entire OrderDetail.vue with the updated version**

Write the complete file content. Key changes from the original:
1. Import `payOrder`, `updateOrderStatus`, `refundOrder` from API
2. Import `PaymentModal` component
3. Add `refunded` to status maps
4. Add payment modal with `@success` handler
5. Add refund button for `paid/cooking/delivering` statuses
6. Add auto-progress timer logic
7. Update `canCancel` to include `cooking`/`delivering`
8. Add `completeTime` to timeline

```vue
<template>
  <div class="order-detail-page">
    <div class="page-body">
      <div v-if="loading" class="detail-loading">
        <el-skeleton :rows="6" animated />
      </div>

      <template v-else-if="order">
        <div class="order-header">
          <h1 class="page-title">订单详情</h1>
          <el-tag
            :type="statusType"
            size="large"
            effect="dark"
            class="status-badge"
          >
            {{ statusText }}
          </el-tag>
        </div>

        <el-row :gutter="24">
          <el-col :xs="24" :md="16">
            <!-- 订单商品 -->
            <el-card class="section-card">
              <template #header>
                <span>订单商品</span>
                <span class="order-id">订单号：{{ order.order_id }}</span>
              </template>
              <div class="order-items">
                <div v-for="item in orderItems" :key="item.item_id || item.dish_id" class="order-item-row">
                  <div class="item-info">
                    <span class="item-name">{{ item.dish_name }}</span>
                    <span class="item-spec" v-if="item.spec_desc">({{ item.spec_desc }})</span>
                  </div>
                  <div class="item-price">¥{{ item.unit_price }}</div>
                  <div class="item-qty">x{{ item.quantity }}</div>
                  <div class="item-subtotal">¥{{ (item.unit_price * item.quantity).toFixed(2) }}</div>
                </div>
              </div>
            </el-card>

            <!-- 时间线 -->
            <el-card class="section-card">
              <template #header>
                <span>订单进度</span>
              </template>
              <el-timeline>
                <el-timeline-item
                  v-for="(step, idx) in timelineSteps"
                  :key="idx"
                  :timestamp="step.time"
                  :type="step.active ? 'primary' : 'info'"
                  :hollow="!step.active"
                >
                  {{ step.label }}
                </el-timeline-item>
              </el-timeline>
            </el-card>
          </el-col>

          <el-col :xs="24" :md="8">
            <!-- 价格详情 -->
            <el-card class="section-card">
              <template #header>
                <span>价格详情</span>
              </template>
              <div class="price-row">
                <span>商品小计</span>
                <span>¥{{ order.total_amount || '0.00' }}</span>
              </div>
              <div class="price-row" v-if="order.discount_amount > 0">
                <span>优惠减免</span>
                <span class="discount">-¥{{ order.discount_amount }}</span>
              </div>
              <el-divider />
              <div class="price-row total-row">
                <span>实付金额</span>
                <span class="total-amount">¥{{ order.actual_amount || order.total_amount || '0.00' }}</span>
              </div>
            </el-card>

            <!-- 操作 -->
            <el-card class="section-card" v-if="canPay || canRefund || canCancel">
              <el-button
                v-if="canPay"
                type="primary"
                style="width: 100%; margin-bottom: 8px"
                @click="showPayModal = true"
              >
                立即支付
              </el-button>
              <el-button
                v-if="canRefund"
                type="warning"
                plain
                style="width: 100%; margin-bottom: 8px"
                @click="handleRefund"
              >
                申请退款
              </el-button>
              <el-button
                v-if="canCancel"
                type="danger"
                plain
                style="width: 100%"
                @click="handleCancel"
              >
                取消订单
              </el-button>
            </el-card>
          </el-col>
        </el-row>
      </template>

      <div v-else class="detail-empty">
        <el-empty description="订单不存在" />
      </div>
    </div>

    <!-- 支付弹窗 -->
    <PaymentModal
      v-model="showPayModal"
      :amount="order?.actual_amount || order?.total_amount || '0.00'"
      @success="handlePaySuccess"
    />
  </div>
</template>

<script setup>
import { ref, computed, onMounted, onUnmounted, inject } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { getOrderDetail, cancelOrder, payOrder, updateOrderStatus, refundOrder } from '@/api/order'
import PaymentModal from '@/components/PaymentModal.vue'

const route = useRoute()
const tracker = inject('$tracker')

const order = ref(null)
const orderItems = ref([])
const loading = ref(true)
const showPayModal = ref(false)

// Auto-progress timers
let progressTimers = []

onMounted(async () => {
  tracker?.track('page_view', {
    page_url: window.location.href
  })
  await loadOrder()
})

onUnmounted(() => {
  clearProgressTimers()
})

async function loadOrder() {
  loading.value = true
  try {
    const res = await getOrderDetail(route.params.id)
    if (res.data.code === 0) {
      const data = res.data.data
      order.value = data.order || data
      orderItems.value = data.items || []
      // Start auto-progress if in a progressable state
      scheduleAutoProgress(order.value?.status)
    }
  } catch (e) {
    console.error('Failed to load order', e)
  } finally {
    loading.value = false
  }
}

function clearProgressTimers() {
  progressTimers.forEach(t => clearTimeout(t))
  progressTimers = []
}

function scheduleAutoProgress(status) {
  clearProgressTimers()
  const orderId = route.params.id
  const delays = { paid: 3000, cooking: 5000, delivering: 8000 }
  const nextStatus = { paid: 'cooking', cooking: 'delivering', delivering: 'completed' }

  if (delays[status]) {
    const timer = setTimeout(async () => {
      try {
        await updateOrderStatus(orderId, { status: nextStatus[status] })
        await loadOrder()
      } catch (e) {
        console.error('Auto-progress failed', e)
      }
    }, delays[status])
    progressTimers.push(timer)
  }
}

async function handlePaySuccess(payMethod) {
  try {
    await payOrder(route.params.id, { payMethod })
    ElMessage.success('支付成功')
    showPayModal.value = false
    await loadOrder()
    tracker?.track('pay', {
      element_id: 'pay_order',
      extra_data: { order_id: route.params.id, pay_method: payMethod }
    })
  } catch (e) {
    ElMessage.error('支付失败，请重试')
    showPayModal.value = false
  }
}

async function handleRefund() {
  try {
    await ElMessageBox.confirm('确定要申请退款吗？退款后无法撤销。', '申请退款', {
      confirmButtonText: '确定退款',
      cancelButtonText: '再想想',
      type: 'warning'
    })
    await refundOrder(route.params.id, { reason: '' })
    ElMessage.success('退款申请已提交')
    await loadOrder()
    tracker?.track('refund', {
      element_id: 'refund_order',
      extra_data: { order_id: route.params.id }
    })
  } catch (e) {
    if (e !== 'cancel') {
      ElMessage.error('退款失败')
    }
  }
}

const statusType = computed(() => {
  const map = {
    pending: 'warning',
    paid: 'primary',
    cooking: 'warning',
    delivering: 'primary',
    completed: 'success',
    cancelled: 'danger',
    refunded: 'danger'
  }
  return map[order.value?.status] || 'info'
})

const statusText = computed(() => {
  const map = {
    pending: '待支付',
    paid: '已支付',
    cooking: '制作中',
    delivering: '配送中',
    completed: '已完成',
    cancelled: '已取消',
    refunded: '已退款'
  }
  return map[order.value?.status] || order.value?.status
})

const canPay = computed(() => order.value?.status === 'pending')
const canRefund = computed(() => ['paid', 'cooking', 'delivering'].includes(order.value?.status))
const canCancel = computed(() => ['pending', 'paid', 'cooking', 'delivering'].includes(order.value?.status))

const timelineSteps = computed(() => {
  const steps = [
    { label: '提交订单', time: order.value?.create_time || '', active: true },
    { label: '支付成功', time: order.value?.pay_time || '', active: !!order.value?.pay_time }
  ]
  if (order.value?.status === 'refunded') {
    steps.push({ label: '已退款', time: '', active: true })
    return steps
  }
  steps.push(
    { label: '商家接单', time: '', active: ['cooking', 'delivering', 'completed'].includes(order.value?.status) },
    { label: '配送中', time: '', active: ['delivering', 'completed'].includes(order.value?.status) },
    { label: '订单完成', time: order.value?.complete_time || '', active: order.value?.status === 'completed' }
  )
  if (order.value?.status === 'cancelled') {
    steps.push({ label: '订单已取消', time: '', active: true })
  }
  return steps
})

async function handleCancel() {
  try {
    await ElMessageBox.confirm('确定要取消此订单吗？', '确认取消', {
      confirmButtonText: '确定',
      cancelButtonText: '再想想',
      type: 'warning'
    })
    await cancelOrder(route.params.id)
    ElMessage.success('订单已取消')
    await loadOrder()
  } catch (e) {
    if (e !== 'cancel') {
      ElMessage.error('取消失败')
    }
  }
}
</script>

<style scoped>
.order-detail-page {
  background: #f5f7fa;
  min-height: 100vh;
}

.page-body {
  max-width: 1200px;
  margin: 0 auto;
  padding: 24px 20px;
}

.detail-loading {
  padding: 40px;
}

.order-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 20px;
}

.page-title {
  font-size: 22px;
  font-weight: 600;
  margin: 0;
}

.status-badge {
  font-size: 14px;
}

.section-card {
  margin-bottom: 16px;
}

.order-id {
  float: right;
  font-size: 13px;
  color: #95a5a6;
}

.order-items {
  padding: 4px 0;
}

.order-item-row {
  display: flex;
  align-items: center;
  padding: 8px 0;
  border-bottom: 1px dashed #eee;
  gap: 12px;
}

.order-item-row:last-child {
  border-bottom: none;
}

.item-info {
  flex: 1;
}

.item-name {
  font-size: 14px;
}

.item-spec {
  font-size: 12px;
  color: #95a5a6;
}

.item-price,
.item-qty,
.item-subtotal {
  font-size: 14px;
  min-width: 60px;
  text-align: center;
}

.item-subtotal {
  color: #e74c3c;
  font-weight: 600;
}

.price-row {
  display: flex;
  justify-content: space-between;
  padding: 6px 0;
  font-size: 14px;
}

.discount {
  color: #27ae60;
}

.total-row {
  font-size: 16px;
  font-weight: 600;
}

.total-amount {
  font-size: 20px;
  font-weight: 700;
  color: #e74c3c;
}

.detail-empty {
  padding: 60px 0;
}
</style>
```

- [ ] **Step 2: Commit**

```bash
git add db-course-dining-frontend/src/views/OrderDetail.vue
git commit -m "feat(frontend): add payment modal, refund button, auto-progress, and new statuses to OrderDetail"
```

---

### Task 11: Update OrderHistory.vue with refunded status

**Files:**
- Modify: `db-course-dining-frontend/src/views/OrderHistory.vue`

- [ ] **Step 1: Add `refunded` to `statusOptions` array**

In the `statusOptions` array (around line 113), add after the `cancelled` entry:

```javascript
  { label: '已退款', value: 'refunded' }
```

- [ ] **Step 2: Add `refunded` to `getStatusType` map**

In the `getStatusType` function (around line 132), add after `cancelled: 'danger'`:

```javascript
    refunded: 'danger'
```

- [ ] **Step 3: Add `refunded` to `getStatusText` map**

In the `getStatusText` function (around line 143), add after `cancelled: '已取消'`:

```javascript
    refunded: '已退款'
```

- [ ] **Step 4: Commit**

```bash
git add db-course-dining-frontend/src/views/OrderHistory.vue
git commit -m "feat(frontend): add refunded status to OrderHistory filters and display"
```

---

### Task 12: Update data generator — add payment, refund, and status progression to user journeys

**Files:**
- Modify: `scripts/data-generator/user-journey-generator.js`

The data generator currently creates track events for user journeys that end at `order_success`. We need to add `pay`, `refund`, and order status progression events to the journey flow.

- [ ] **Step 1: Add `pay` and `refund` to `STATE_TO_EVENT_TYPE`**

Find the `STATE_TO_EVENT_TYPE` object (around line 88) and add these entries:

```javascript
  pay: 'pay',
  refund: 'refund',
```

- [ ] **Step 2: Add `pay` and `refund` to `STATE_TO_URL`**

Find the `STATE_TO_URL` object and add:

```javascript
  pay: '/order',
  refund: '/order',
```

- [ ] **Step 3: Add payment and refund states to journey templates**

In the `DEFAULT_TEMPLATES` object, modify the templates that end with `order_success`. For each of `search_order`, `recommend_order`, and `reorder`, change the `order_success` state to branch into paid/refund paths.

Replace the `order_success` state definition in each template. Find the `order_success` key in each template and replace it with:

```javascript
order_success: {
  next: {
    pay: 1.0
  }
},
pay: {
  next: {
    refund: 0.1,
    exit: 0.9
  }
},
refund: {
  next: {
    exit: 1.0
  }
}
```

This applies to the `search_order`, `recommend_order`, and `reorder` templates.

- [ ] **Step 4: Add `pay` and `refund` extra_data in `getExtraData`**

Find the `getExtraData` function (around line 290). Add a new branch after the `form_submit` branch:

```javascript
} else if (event.state === 'pay') {
  extra.pay_method = Math.random() < 0.6 ? 'alipay' : 'wechat';
  extra.order_amount = event.orderAmount || 0;
} else if (event.state === 'refund') {
  extra.refund_reason = '用户申请退款';
}
```

- [ ] **Step 5: Commit**

```bash
git add scripts/data-generator/user-journey-generator.js
git commit -m "feat(generator): add pay and refund events to user journey templates"
```

---

### Task 13: Add integration tests for pay, advanceStatus, and refund endpoints

**Files:**
- Modify: `db-course-dining/src/test/java/com/db/course/dining/OrderApiIntegrationTest.java`

- [ ] **Step 1: Add test methods for the new endpoints**

Add these test methods at the end of the `OrderApiIntegrationTest` class (before the closing `}`):

```java
@Test
@Order(8)
void payOrder_success_returnsPaidStatus() throws Exception {
    // Register a user and create an order first
    String token = registerTestUser("13900008888", "PayTestUser");
    String orderId = createTestOrder(token);

    mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(0))
            .andExpect(jsonPath("$.data.status").value("paid"))
            .andExpect(jsonPath("$.data.orderId").value(orderId))
            .andExpect(jsonPath("$.data.payTime").isString());
}

@Test
@Order(9)
void payOrder_invalidPayMethod_returnsError() throws Exception {
    String token = registerTestUser("13900008889", "PayInvalidUser");
    String orderId = createTestOrder(token);

    mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("payMethod", "credit_card"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(-1));
}

@Test
@Order(10)
void payOrder_alreadyPaid_returnsError() throws Exception {
    String token = registerTestUser("13900008890", "PayTwiceUser");
    String orderId = createTestOrder(token);

    // Pay once
    mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("payMethod", "wechat"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.data.status").value("paid"));

    // Try to pay again
    mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(-1));
}

@Test
@Order(11)
void advanceStatus_paidToCooking_success() throws Exception {
    String token = registerTestUser("13900008891", "AdvanceUser");
    String orderId = createTestOrder(token);

    // Pay first
    mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
            .andExpect(status().isOk());

    // Advance to cooking
    mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("status", "cooking"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.data.status").value("cooking"));

    // Advance to delivering
    mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("status", "delivering"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.data.status").value("delivering"));

    // Advance to completed
    mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("status", "completed"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.data.status").value("completed"));
}

@Test
@Order(12)
void advanceStatus_invalidTransition_returnsError() throws Exception {
    String token = registerTestUser("13900008892", "InvalidAdvanceUser");
    String orderId = createTestOrder(token);

    // Try to skip to completed from pending (should fail)
    mockMvc.perform(put("/api/v1/orders/{id}/status", orderId)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("status", "completed"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(-1));
}

@Test
@Order(13)
void refundOrder_paid_success() throws Exception {
    String token = registerTestUser("13900008893", "RefundUser");
    String orderId = createTestOrder(token);

    // Pay first
    mockMvc.perform(post("/api/v1/orders/{id}/pay", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("payMethod", "alipay"))))
            .andExpect(status().isOk());

    // Refund
    mockMvc.perform(post("/api/v1/orders/{id}/refund", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("reason", "不想吃了"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(0))
            .andExpect(jsonPath("$.data.status").value("refunded"));
}

@Test
@Order(14)
void refundOrder_pending_returnsError() throws Exception {
    String token = registerTestUser("13900008894", "RefundPendingUser");
    String orderId = createTestOrder(token);

    // Try to refund a pending order (should fail)
    mockMvc.perform(post("/api/v1/orders/{id}/refund", orderId)
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(Map.of("reason", "test"))))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(-1));
}

// Helper methods
private String registerTestUser(String phone, String nickname) throws Exception {
    String registerJson = objectMapper.writeValueAsString(Map.of(
            "phone", phone,
            "password", "testPass123",
            "nickname", nickname,
            "city", "深圳"
    ));
    var result = mockMvc.perform(post("/api/v1/auth/register")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(registerJson))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(0))
            .andReturn();
    String responseBody = result.getResponse().getContentAsString();
    return objectMapper.readTree(responseBody).path("data").path("token").asText();
}

private String createTestOrder(String token) throws Exception {
    Map<String, Object> orderRequest = Map.of(
            "restaurant_id", "r_001",
            "device_id", "d_test_device_pay",
            "items", List.of(
                    Map.of("dish_id", "dish_001", "quantity", 1)
            )
    );
    var result = mockMvc.perform(post("/api/v1/orders")
                    .header("Authorization", "Bearer " + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(orderRequest)))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.code").value(0))
            .andReturn();
    String responseBody = result.getResponse().getContentAsString();
    return objectMapper.readTree(responseBody).path("data").path("order_id").asText();
}
```

- [ ] **Step 2: Run the tests**

Run: `cd /home/xmg333/db-course && mvn test -pl db-course-dining -Dtest=OrderApiIntegrationTest -Dspring.profiles.active=test 2>&1 | tail -40`
Expected: All tests pass

- [ ] **Step 3: Commit**

```bash
git add db-course-dining/src/test/java/com/db/course/dining/OrderApiIntegrationTest.java
git commit -m "test(order): add integration tests for pay, advanceStatus, and refund endpoints"
```

---

### Task 14: Verify full backend compilation and test suite

- [ ] **Step 1: Full Maven compile**

Run: `cd /home/xmg333/db-course && mvn clean compile -DskipTests -q`
Expected: BUILD SUCCESS

- [ ] **Step 2: Run full dining module test suite**

Run: `cd /home/xmg333/db-course && mvn test -pl db-course-dining 2>&1 | tail -40`
Expected: All tests pass

- [ ] **Step 3: Final commit if any fixups needed**

```bash
git add -A
git commit -m "chore: fixup after full test suite run" || echo "No changes to commit"
```
