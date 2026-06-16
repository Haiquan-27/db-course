<template>
  <div class="order-confirm-page">
    <div class="page-body">
      <h1 class="page-title">确认订单</h1>

      <div v-if="cartStore.items.length === 0" class="empty-cart">
        <el-empty description="购物车为空">
          <el-button type="primary" @click="$router.push('/')">去逛逛</el-button>
        </el-empty>
      </div>

      <template v-else>
        <el-row :gutter="24">
          <el-col :xs="24" :md="16">
            <!-- 商品列表 -->
            <el-card class="section-card">
              <template #header>
                <span>商品清单</span>
                <span class="restaurant-name-tag">{{ cartStore.restaurantName }}</span>
              </template>
              <div class="order-items-list">
                <OrderItem
                  v-for="item in cartStore.items"
                  :key="item.dish_id + item.sku_id"
                  :item="item"
                  :show-actions="true"
                  @add="handleAdd"
                  @remove="handleRemove"
                />
              </div>
            </el-card>

            <!-- 备注 -->
            <el-card class="section-card">
              <template #header>
                <span>备注信息</span>
              </template>
              <el-input
                v-model="remark"
                type="textarea"
                :rows="3"
                placeholder="如有特殊要求请在此备注（如：少辣、不要葱等）"
                maxlength="200"
                show-word-limit
              />
            </el-card>
          </el-col>

          <el-col :xs="24" :md="8">
            <!-- 价格明细 -->
            <el-card class="section-card price-card">
              <template #header>
                <span>价格明细</span>
              </template>
              <div class="price-row">
                <span>商品小计</span>
                <span>¥{{ cartStore.totalAmount.toFixed(2) }}</span>
              </div>
              <div class="price-row">
                <span>配送费</span>
                <span>¥0.00</span>
              </div>
              <el-divider />
              <div class="price-row total-row">
                <span>应付总额</span>
                <span class="total-amount">¥{{ cartStore.totalAmount.toFixed(2) }}</span>
              </div>
              <el-button
                type="warning"
                size="large"
                style="width: 100%; margin-top: 16px"
                :loading="submitting"
                @click="handleSubmit"
              >
                提交订单
              </el-button>
            </el-card>
          </el-col>
        </el-row>
      </template>
    </div>
  </div>
</template>

<script setup>
import { ref, inject } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { useCartStore } from '@/stores/cart'
import OrderItem from '@/components/OrderItem.vue'

const router = useRouter()
const tracker = inject('$tracker')
const cartStore = useCartStore()

const remark = ref('')
const submitting = ref(false)

function handleAdd(item) {
  cartStore.addItem({
    dish_id: item.dish_id,
    name: item.dish_name,
    price: item.price ?? item.unit_price,
    restaurant_id: cartStore.restaurantId,
    restaurant_name: cartStore.restaurantName,
    sku_id: item.sku_id || '',
    image_url: item.image_url || ''
  })
}

function handleRemove(item) {
  cartStore.removeItem(item.dish_id, item.sku_id)
}

async function handleSubmit() {
  if (cartStore.items.length === 0) {
    ElMessage.warning('购物车为空')
    return
  }
  submitting.value = true
  try {
    const deviceId = tracker?._deviceId || localStorage.getItem('dine_device_id') || ''
    const result = await cartStore.checkout(remark.value, deviceId)
    tracker?.track('form_submit', {
      element_id: 'order_submit',
      extra_data: { order_id: result.order_id, amount: result.actual_amount }
    })
    ElMessage.success('下单成功')
    router.push(`/order/${result.order_id}`)
  } catch (e) {
    ElMessage.error(e.message || '下单失败，请重试')
  } finally {
    submitting.value = false
  }
}
</script>

<style scoped>
.order-confirm-page {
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

.empty-cart {
  padding: 60px 0;
}

.section-card {
  margin-bottom: 16px;
}

.restaurant-name-tag {
  float: right;
  font-size: 13px;
  color: #e67e22;
}

.order-items-list {
  padding: 4px 0;
}

.price-card {
  position: sticky;
  top: 80px;
}

.price-row {
  display: flex;
  justify-content: space-between;
  padding: 6px 0;
  font-size: 14px;
  color: #2c3e50;
}

.total-row {
  font-size: 16px;
  font-weight: 600;
}

.total-amount {
  font-size: 24px;
  font-weight: 700;
  color: #e74c3c;
}
</style>
