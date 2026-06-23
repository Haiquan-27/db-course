<template>
  <div class="cart-page">
    <div class="page-body">
      <h1 class="page-title">购物车</h1>

      <div v-if="cartStore.items.length === 0" class="empty-cart">
        <el-empty description="购物车为空">
          <el-button type="primary" @click="$router.push('/')">去逛逛</el-button>
        </el-empty>
      </div>

      <template v-else>
        <el-row :gutter="24">
          <el-col :xs="24" :md="16">
            <el-card class="section-card">
              <template #header>
                <span>商品清单</span>
                <span v-if="cartStore.restaurantName" class="restaurant-name-tag">{{ cartStore.restaurantName }}</span>
              </template>
              <div class="cart-items-list">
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
          </el-col>

          <el-col :xs="24" :md="8">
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
                @click="$router.push('/order/confirm')"
              >
                去结算
              </el-button>
              <el-button
                style="width: 100%; margin-top: 8px"
                @click="$router.push('/')">
                继续点餐
              </el-button>
            </el-card>
          </el-col>
        </el-row>
      </template>
    </div>
  </div>
</template>

<script setup>
import { onMounted, inject } from 'vue'
import { useRouter } from 'vue-router'
import { useCartStore } from '@/stores/cart'
import OrderItem from '@/components/OrderItem.vue'

const router = useRouter()
const cartStore = useCartStore()
const tracker = inject('$tracker')

onMounted(() => {
  tracker?.track('cart_view', {
    restaurant_id: cartStore.restaurantId,
    extra_data: {
      item_count: cartStore.items.length,
      total_amount: cartStore.totalAmount
    }
  })
})

function handleAdd(item) {
  tracker?.track('add_to_cart', {
    restaurant_id: cartStore.restaurantId,
    extra_data: {
      dish_id: item.dish_id,
      dish_name: item.dish_name,
      quantity: 1,
      price: item.price ?? item.unit_price
    }
  })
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
  tracker?.track('remove_from_cart', {
    restaurant_id: cartStore.restaurantId,
    extra_data: {
      dish_id: item.dish_id,
      dish_name: item.dish_name
    }
  })
  cartStore.removeItem(item.dish_id, item.sku_id)
}
</script>

<style scoped>
.cart-page {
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

.cart-items-list {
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
