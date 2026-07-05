<template>
  <div class="dish-detail" v-loading="loading">
    <div v-if="error" class="error-state">
      <el-empty :description="error" />
      <el-button @click="$router.back()">返回</el-button>
    </div>
    <template v-else-if="detail">
      <div class="detail-header">
        <el-button text @click="$router.back()">← 返回</el-button>
      </div>
      <div class="detail-content">
        <div class="dish-image">
          <el-image :src="detail.image_url || '/img/dish/default.svg'" fit="cover">
            <template #error>
              <div class="img-placeholder"><el-icon :size="40"><Bowl /></el-icon></div>
            </template>
          </el-image>
        </div>
        <div class="dish-info">
          <h1 class="dish-name">
            {{ detail.name }}
            <el-tag v-if="detail.is_recommended" type="danger" size="small">招牌</el-tag>
          </h1>
          <div class="dish-price-row">
            <span class="price">¥{{ detail.price }}</span>
            <span v-if="detail.original_price && detail.original_price > detail.price" class="original-price">¥{{ detail.original_price }}</span>
          </div>
          <p class="dish-desc" v-if="detail.description">{{ detail.description }}</p>
          <div class="dish-tags" v-if="tagList.length || tasteList.length || detail.cuisine_tag">
            <el-tag v-for="t in tagList" :key="'t'+t" size="small" type="info">{{ t }}</el-tag>
            <el-tag v-if="detail.cuisine_tag" size="small">{{ detail.cuisine_tag }}</el-tag>
            <el-tag v-for="t in tasteList" :key="'k'+t" size="small" type="warning">{{ t }}</el-tag>
          </div>
          <div class="dish-stats">
            <span v-if="detail.sales_count !== undefined && detail.sales_count !== null">已售 {{ detail.sales_count }}</span>
            <span v-if="detail.like_count !== undefined && detail.like_count !== null">{{ detail.like_count }} 赞</span>
          </div>
          <div class="dish-restaurant" v-if="detail.restaurant_id">
            <el-button text type="primary" @click="goToRestaurant">查看所属餐厅 →</el-button>
          </div>
          <div class="dish-action">
            <el-button type="primary" size="large" :disabled="detail.is_available === false" @click="addToCart">加入购物车</el-button>
          </div>
        </div>
      </div>
    </template>
  </div>
</template>

<script setup>
import { ref, computed, onMounted } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Bowl } from '@element-plus/icons-vue'
import { getMenuItemDetail } from '@/api/menu'
import { useCartStore } from '@/stores/cart'

const route = useRoute()
const router = useRouter()
const cart = useCartStore()
const detail = ref(null)
const loading = ref(true)
const error = ref('')

const tagList = computed(() => detail.value?.tags ? detail.value.tags.split(',').filter(Boolean) : [])
const tasteList = computed(() => detail.value?.taste_tags ? detail.value.taste_tags.split(',').filter(Boolean) : [])

async function loadDetail() {
  loading.value = true
  error.value = ''
  try {
    const res = await getMenuItemDetail(route.params.id)
    if (res.data.code === 0 && res.data.data) detail.value = res.data.data
    else error.value = res.data.msg || '菜品不存在'
  } catch (e) {
    error.value = '加载失败'
  } finally {
    loading.value = false
  }
}

function addToCart() {
  cart.addItem(detail.value)
  ElMessage.success('已加入购物车')
}

function goToRestaurant() {
  if (detail.value?.restaurant_id) router.push(`/restaurant/${detail.value.restaurant_id}`)
}

onMounted(loadDetail)
</script>

<style scoped>
.dish-detail { max-width: 900px; margin: 0 auto; padding: 20px; }
.error-state { text-align: center; padding: 40px; }
.detail-header { margin-bottom: 12px; }
.detail-content { display: flex; gap: 24px; }
.dish-image { width: 360px; height: 360px; flex-shrink: 0; border-radius: 12px; overflow: hidden; }
.dish-image .el-image, .img-placeholder { width: 100%; height: 100%; }
.img-placeholder { background: #f5f5f5; display: flex; align-items: center; justify-content: center; color: #ccc; }
.dish-info { flex: 1; min-width: 0; }
.dish-name { font-size: 24px; margin: 0 0 12px; display: flex; align-items: center; gap: 8px; }
.dish-price-row { margin-bottom: 16px; }
.price { font-size: 28px; font-weight: 700; color: #e74c3c; }
.original-price { font-size: 16px; color: #999; text-decoration: line-through; margin-left: 8px; }
.dish-desc { color: #666; line-height: 1.6; margin-bottom: 16px; }
.dish-tags { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 12px; }
.dish-stats { color: #999; font-size: 13px; margin-bottom: 16px; display: flex; gap: 16px; }
.dish-restaurant { margin-bottom: 20px; }
@media (max-width: 768px) {
  .detail-content { flex-direction: column; }
  .dish-image { width: 100%; height: 240px; }
}
</style>
