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
              <div class="action-row">
                <el-button
                  v-if="canPay"
                  class="action-btn"
                  type="primary"
                  @click="showPayModal = true"
                >
                  立即支付
                </el-button>
                <el-button
                  v-if="canRefund"
                  class="action-btn"
                  type="warning"
                  plain
                  @click="handleRefund"
                >
                  申请退款
                </el-button>
                <el-button
                  v-if="canCancel"
                  class="action-btn"
                  type="danger"
                  plain
                  @click="handleCancel"
                >
                  取消订单
                </el-button>
              </div>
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

.action-row {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

/* Stretch every button to full width and remove the inline-block descender gap
   that otherwise makes solid (primary) and plain (warning/danger) buttons look
   vertically/horizontally misaligned. */
.action-row .action-btn {
  width: 100%;
  margin-left: 0;
  margin-right: 0;
  display: flex;
  justify-content: center;
  align-items: center;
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
