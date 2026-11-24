<template>
  <div class="order-history-page">
    <div class="page-body">
      <h1 class="page-title">我的订单</h1>

      <!-- 状态筛选 -->
      <el-card class="filter-card">
        <div class="status-filters">
          <el-tag
            v-for="s in statusOptions"
            :key="s.value"
            :type="currentStatus === s.value ? 'warning' : 'info'"
            :effect="currentStatus === s.value ? 'dark' : 'plain'"
            class="status-filter-tag"
            @click="filterByStatus(s.value)"
          >
            {{ s.label }}
          </el-tag>
        </div>
      </el-card>

      <!-- 订单列表 -->
      <div v-if="loading" class="history-loading">
        <el-skeleton :rows="5" animated />
      </div>

      <div v-else-if="orders.length === 0" class="history-empty">
        <el-empty description="暂无订单">
          <el-button type="primary" @click="$router.push('/')">去下单</el-button>
        </el-empty>
      </div>

      <div v-else class="order-list">
        <el-card
          v-for="order in orders"
          :key="order.order_id || order.id"
          class="order-card"
          shadow="hover"
          @click="goToDetail(order)"
        >
          <div class="order-card-header">
            <span class="order-number">订单号：{{ order.order_id || order.id }}</span>
            <el-tag
              :type="getStatusType(order.status)"
              effect="dark"
              size="small"
            >
              {{ getStatusText(order.status) }}
            </el-tag>
          </div>
          <div class="order-card-body">
            <div class="order-restaurant">
              <el-image
                :src="order.restaurant_image || restaurantCover(order.restaurant_id, order.cuisine_type) || '/img/restaurant/default.svg'"
                fit="cover"
                class="order-restaurant-img"
              >
                <template #error>
                  <div class="order-img-placeholder">
                    <el-icon :size="24"><Shop /></el-icon>
                  </div>
                </template>
              </el-image>
              <div class="order-restaurant-info">
                <h4 class="order-restaurant-name">{{ order.restaurant_name || '餐厅' }}</h4>
                <p class="order-time">{{ formatTime(order.create_time) }}</p>
              </div>
            </div>
            <div class="order-amount">
              <span class="amount-label">实付</span>
              <span class="amount-value">¥{{ order.actual_amount || order.total_amount }}</span>
            </div>
          </div>
          <div class="order-card-footer" v-if="order.remark">
            <span class="remark-label">备注：</span>
            <span class="remark-text">{{ order.remark }}</span>
          </div>
        </el-card>
      </div>

      <!-- 分页 -->
      <div class="pagination-wrap" v-if="total > pageSize">
        <el-pagination
          v-model:current-page="currentPage"
          :page-size="pageSize"
          :total="total"
          layout="prev, pager, next"
          @current-change="loadOrders"
        />
      </div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, inject } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Shop } from '@element-plus/icons-vue'
import { useUserStore } from '@/stores/user'
import { getUserOrders } from '@/api/order'
import { restaurantCover } from '@/utils/restaurantImage'

const router = useRouter()
const route = useRoute()
const userStore = useUserStore()
const tracker = inject('$tracker')

const orders = ref([])
const total = ref(0)
const currentPage = ref(1)
const pageSize = ref(10)
const loading = ref(false)
const currentStatus = ref('')

const statusOptions = [
  { label: '全部', value: '' },
  { label: '待支付', value: 'pending' },
  { label: '已支付', value: 'paid' },
  { label: '制作中', value: 'cooking' },
  { label: '配送中', value: 'delivering' },
  { label: '已完成', value: 'completed' },
  { label: '已取消', value: 'cancelled' },
  { label: '已退款', value: 'refunded' }
]

onMounted(async () => {
  if (!userStore.isLoggedIn) {
    ElMessage.warning('请先登录')
    router.push({ path: '/login', query: { redirect: route.fullPath } })
    return
  }
  tracker?.track('page_view', { page_url: window.location.href })
  await loadOrders()
})

function getStatusType(status) {
  const map = {
    pending: 'warning',
    paid: 'primary',
    cooking: 'warning',
    delivering: 'primary',
    completed: 'success',
    cancelled: 'danger',
    refunded: 'danger'
  }
  return map[status] || 'info'
}

function getStatusText(status) {
  const map = {
    pending: '待支付',
    paid: '已支付',
    cooking: '制作中',
    delivering: '配送中',
    completed: '已完成',
    cancelled: '已取消',
    refunded: '已退款'
  }
  return map[status] || status
}

function formatTime(time) {
  if (!time) return ''
  return time.replace('T', ' ').substring(0, 19)
}

function filterByStatus(status) {
  currentStatus.value = status
  currentPage.value = 1
  loadOrders()
}

async function loadOrders() {
  loading.value = true
  try {
    const params = {
      page: currentPage.value,
      size: pageSize.value
    }
    if (currentStatus.value) {
      params.status = currentStatus.value
    }
    const res = await getUserOrders(params)
    if (res.data.code === 0) {
      orders.value = res.data.data?.list || []
      total.value = res.data.data?.total || 0
    }
  } catch (e) {
    console.error('Failed to load orders', e)
  } finally {
    loading.value = false
  }
}

function goToDetail(order) {
  router.push(`/order/${order.order_id || order.id}`)
}
</script>

<style scoped>
.order-history-page {
  background: #f5f7fa;
  min-height: 100vh;
}

.page-body {
  max-width: 1200px;
  margin: 0 auto;
  padding: 24px 20px;
}

.page-title {
  font-size: 22px;
  font-weight: 600;
  margin: 0 0 20px;
}

.filter-card {
  margin-bottom: 16px;
}

.status-filters {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.status-filter-tag {
  cursor: pointer;
}

.history-loading {
  padding: 40px;
}

.history-empty {
  padding: 60px 0;
}

.order-list {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.order-card {
  cursor: pointer;
  border-radius: 8px;
}

.order-card-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 12px;
}

.order-number {
  font-size: 13px;
  color: #95a5a6;
}

.order-card-body {
  display: flex;
  justify-content: space-between;
  align-items: center;
}

.order-restaurant {
  display: flex;
  align-items: center;
  gap: 12px;
}

.order-restaurant-img {
  width: 60px;
  height: 60px;
  border-radius: 8px;
}

.order-img-placeholder {
  width: 60px;
  height: 60px;
  background: #f0f0f0;
  display: flex;
  align-items: center;
  justify-content: center;
  border-radius: 8px;
  color: #bbb;
}

.order-restaurant-name {
  margin: 0 0 4px;
  font-size: 16px;
  font-weight: 600;
}

.order-time {
  margin: 0;
  font-size: 13px;
  color: #95a5a6;
}

.order-amount {
  text-align: right;
}

.amount-label {
  font-size: 12px;
  color: #95a5a6;
  display: block;
}

.amount-value {
  font-size: 20px;
  font-weight: 700;
  color: #e74c3c;
}

.order-card-footer {
  margin-top: 8px;
  padding-top: 8px;
  border-top: 1px dashed #eee;
  font-size: 13px;
}

.remark-label {
  color: #95a5a6;
}

.remark-text {
  color: #7f8c8d;
}

.pagination-wrap {
  display: flex;
  justify-content: center;
  padding: 24px 0;
}
</style>
