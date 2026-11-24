<template>
  <div class="restaurant-detail-page">
    <div v-if="loading" class="detail-loading">
      <el-skeleton :rows="8" animated />
    </div>
    <template v-else-if="restaurant">
      <!-- 餐厅信息头部 -->
      <div class="restaurant-header">
        <div class="header-bg">
          <el-image
            :src="restaurant.image_url || restaurantCover(restaurant.restaurant_id, restaurant.cuisine_type) || '/img/restaurant/default.svg'"
            fit="cover"
            class="header-bg-img"
          >
            <template #error>
              <div class="header-bg-placeholder" />
            </template>
          </el-image>
        </div>
        <div class="header-info">
          <div class="header-info-inner">
            <h1 class="restaurant-name">{{ restaurant.name }}</h1>
            <div class="restaurant-rating">
              <el-rate
                :model-value="restaurant.avg_rating || 0"
                disabled
                show-score
                score-template="{value}"
              />
              <span class="rating-sales" v-if="restaurant.sales_count">
                月售 {{ restaurant.sales_count > 999 ? (restaurant.sales_count / 1000).toFixed(1) + 'k' : restaurant.sales_count }}
              </span>
            </div>
            <div class="restaurant-tags" v-if="tagList.length">
              <el-tag
                v-for="t in tagList"
                :key="t"
                size="small"
                type="warning"
                effect="plain"
              >
                {{ t }}
              </el-tag>
            </div>
            <div class="restaurant-meta">
              <span>{{ restaurant.cuisine_type }}</span>
              <span v-if="restaurant.price_level">
                {{ '¥'.repeat(restaurant.price_level) }}
              </span>
              <span v-if="restaurant.address">{{ restaurant.address }}</span>
            </div>
          </div>
        </div>
      </div>

      <!-- Tabs: 菜单 / 信息 -->
      <div class="detail-body">
        <el-tabs v-model="activeTab">
          <el-tab-pane label="点餐" name="menu">
            <div v-if="categories.length === 0" class="menu-empty">
              <el-empty description="暂无菜品" />
            </div>
            <div v-for="cat in categories" :key="cat.category_id || cat.id" class="menu-category">
              <h3 class="category-title">{{ cat.name || cat.category_name }}</h3>
              <el-row :gutter="16">
                <el-col
                  v-for="dish in getDishesByCategory(cat.category_id || cat.id)"
                  :key="dish.dish_id || dish.id"
                  :xs="24"
                  :sm="12"
                  :md="8"
                  style="margin-bottom: 12px"
                  @click="goToDish(dish)"
                >
                  <MenuItemCard
                    :item="dish"
                    :count="getItemCount(dish)"
                    @add="addToCart"
                    @remove="removeFromCart"
                  />
                </el-col>
              </el-row>
            </div>
          </el-tab-pane>
          <el-tab-pane label="商家信息" name="info">
            <el-card>
              <div class="info-section">
                <h4>餐厅地址</h4>
                <p>{{ restaurant.address || '暂无地址信息' }}</p>
              </div>
              <el-divider />
              <div class="info-section">
                <h4>营业时间</h4>
                <p>{{ restaurant.business_hours || '暂无营业时间' }}</p>
              </div>
              <el-divider />
              <div class="info-section">
                <h4>餐厅简介</h4>
                <p>{{ restaurant.description || '暂无介绍' }}</p>
              </div>
            </el-card>
          </el-tab-pane>
        </el-tabs>
      </div>

      <!-- 底部购物车栏 -->
      <div class="cart-bar" v-if="cartStore.itemCount > 0">
        <div class="cart-bar-inner">
          <el-badge :value="cartStore.itemCount" :max="99" class="cart-badge">
            <el-button
              type="warning"
              circle
              :icon="ShoppingCart"
              size="large"
              @click="showCartDrawer = true"
            />
          </el-badge>
          <div class="cart-summary">
            <span class="cart-total">¥{{ cartStore.totalAmount.toFixed(2) }}</span>
            <span class="cart-restaurant">{{ cartStore.restaurantName }}</span>
          </div>
          <el-button type="warning" size="large" @click="goToCheckout">
            去结算
          </el-button>
        </div>
      </div>

      <!-- 购物车抽屉 -->
      <el-drawer
        v-model="showCartDrawer"
        title="购物车"
        size="300px"
        direction="rtl"
      >
        <div class="cart-items">
          <OrderItem
            v-for="item in cartStore.items"
            :key="item.dish_id + item.sku_id"
            :item="item"
            :show-actions="true"
            @add="addToCart"
            @remove="removeFromCart"
          />
        </div>
        <div class="cart-drawer-footer">
          <div class="cart-drawer-total">
            合计：<span class="total-price">¥{{ cartStore.totalAmount.toFixed(2) }}</span>
          </div>
          <el-button type="warning" style="width: 100%" @click="goToCheckout">
            去结算
          </el-button>
        </div>
      </el-drawer>
    </template>
    <div v-else class="detail-empty">
      <el-empty description="餐厅不存在" />
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, inject, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ShoppingCart } from '@element-plus/icons-vue'
import { getRestaurantDetail, getRestaurantMenu } from '@/api/restaurant'
import { useCartStore } from '@/stores/cart'
import { restaurantCover } from '@/utils/restaurantImage'
import MenuItemCard from '@/components/MenuItemCard.vue'
import OrderItem from '@/components/OrderItem.vue'

const route = useRoute()
const router = useRouter()
const tracker = inject('$tracker')
const cartStore = useCartStore()

const restaurant = ref(null)
const categories = ref([])
const menuItems = ref([])
const loading = ref(true)
const activeTab = ref('menu')
const showCartDrawer = ref(false)

const tagList = computed(() => {
  if (!restaurant.value?.tags) return []
  return restaurant.value.tags.split(',').filter(Boolean)
})

onMounted(async () => {
  const id = route.params.id
  tracker?.track('page_view', {
    restaurant_id: id,
    page_url: window.location.href
  })
  await loadData(id)
})

watch(activeTab, (newTab) => {
  tracker?.track('menu_tab_switch', {
    restaurant_id: route.params.id,
    extra_data: { tab_name: newTab }
  })
})

async function loadData(id) {
  loading.value = true
  try {
    const [detailRes, menuRes] = await Promise.all([
      getRestaurantDetail(id),
      getRestaurantMenu(id)
    ])
    if (detailRes.data.code === 0) {
      restaurant.value = detailRes.data.data?.restaurant || detailRes.data.data
    }
    if (menuRes.data.code === 0) {
      categories.value = menuRes.data.data?.categories || []
      menuItems.value = menuRes.data.data?.items || []
    }
  } catch (e) {
    console.error('Failed to load restaurant', e)
  } finally {
    loading.value = false
  }
}

function getDishesByCategory(categoryId) {
  return menuItems.value.filter(
    item => (item.category_id || item.categoryId) === categoryId
  )
}

function getItemCount(dish) {
  const item = cartStore.items.find(
    i => i.dish_id === (dish.dish_id || dish.id)
  )
  return item ? item.quantity : 0
}

function addToCart(dish) {
  tracker?.track('click', {
    element_id: 'add_to_cart',
    restaurant_id: route.params.id,
    extra_data: { dish_name: dish.name, dish_id: dish.dish_id || dish.id }
  })
  cartStore.addItem({
    ...dish,
    restaurant_id: route.params.id,
    restaurant_name: restaurant.value?.name
  })
}

function removeFromCart(dish) {
  cartStore.removeItem(dish.dish_id || dish.id, dish.sku_id || '')
}

function goToCheckout() {
  router.push({
    path: '/order/confirm',
    query: { restaurant_id: route.params.id }
  })
}

function goToDish(dish) {
  const id = dish.dish_id || dish.id
  if (id) router.push(`/dish/${id}`)
}
</script>

<style scoped>
.restaurant-detail-page {
  min-height: 100vh;
  padding-bottom: 80px;
}

.detail-loading {
  max-width: 1200px;
  margin: 0 auto;
  padding: 40px 20px;
}

.restaurant-header {
  position: relative;
}

.header-bg {
  height: 240px;
  overflow: hidden;
}

.header-bg-img {
  width: 100%;
  height: 100%;
}

.header-bg-placeholder {
  width: 100%;
  height: 100%;
  background: linear-gradient(135deg, #e67e22, #f39c12);
}

.header-info {
  max-width: 1200px;
  margin: 0 auto;
  padding: 0 20px;
  position: relative;
  margin-top: -40px;
}

.header-info-inner {
  background: #fff;
  border-radius: 12px;
  padding: 24px;
  box-shadow: 0 2px 12px rgba(0, 0, 0, 0.08);
}

.restaurant-name {
  margin: 0 0 8px;
  font-size: 24px;
  font-weight: 700;
}

.restaurant-rating {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 8px;
}

.rating-sales {
  font-size: 13px;
  color: #7f8c8d;
}

.restaurant-tags {
  display: flex;
  gap: 6px;
  margin-bottom: 8px;
  flex-wrap: wrap;
}

.restaurant-meta {
  display: flex;
  gap: 16px;
  font-size: 14px;
  color: #7f8c8d;
  flex-wrap: wrap;
}

.restaurant-meta span {
  max-width: 300px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.detail-body {
  max-width: 1200px;
  margin: 0 auto;
  padding: 24px 20px;
}

.menu-empty {
  padding: 60px 0;
}

.menu-category {
  margin-bottom: 24px;
}

.category-title {
  font-size: 18px;
  font-weight: 600;
  color: #2c3e50;
  margin: 0 0 12px;
  padding-left: 12px;
  border-left: 3px solid #e67e22;
}

.info-section h4 {
  margin: 0 0 6px;
  color: #2c3e50;
}

.info-section p {
  margin: 0;
  color: #7f8c8d;
}

.cart-bar {
  position: fixed;
  bottom: 0;
  left: 0;
  right: 0;
  background: #fff;
  border-top: 1px solid #e4e7ed;
  box-shadow: 0 -2px 10px rgba(0, 0, 0, 0.06);
  z-index: 200;
}

.cart-bar-inner {
  max-width: 1200px;
  margin: 0 auto;
  display: flex;
  align-items: center;
  padding: 10px 20px;
  gap: 12px;
}

.cart-badge {
  margin-right: 4px;
}

.cart-summary {
  flex: 1;
}

.cart-total {
  font-size: 20px;
  font-weight: 700;
  color: #e74c3c;
}

.cart-restaurant {
  font-size: 12px;
  color: #95a5a6;
  margin-left: 8px;
}

.cart-items {
  padding: 8px 0;
}

.cart-drawer-footer {
  position: sticky;
  bottom: 0;
  background: #fff;
  padding: 16px;
  border-top: 1px solid #eee;
}

.cart-drawer-total {
  text-align: center;
  margin-bottom: 12px;
  font-size: 16px;
}

.total-price {
  font-size: 24px;
  font-weight: 700;
  color: #e74c3c;
}

.detail-empty {
  padding: 60px 0;
}
</style>
