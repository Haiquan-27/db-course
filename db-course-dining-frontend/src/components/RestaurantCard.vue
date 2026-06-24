<template>
  <el-card
    :body-style="{ padding: '0px' }"
    shadow="hover"
    class="restaurant-card"
    @click="$emit('click', restaurant)"
  >
    <div class="card-image">
      <el-image
        :src="restaurant.image_url || defaultImage || '/img/restaurant/default.png'"
        fit="cover"
        class="card-img"
      >
        <template #error>
          <div class="img-placeholder">
            <el-icon :size="40"><Shop /></el-icon>
          </div>
        </template>
      </el-image>
      <div class="card-tags" v-if="restaurant.tags">
        <el-tag
          v-for="tag in tagList.slice(0, 2)"
          :key="tag"
          size="small"
          type="warning"
          class="card-tag"
        >
          {{ tag }}
        </el-tag>
      </div>
    </div>
    <div class="card-body">
      <h3 class="card-name">{{ restaurant.name }}</h3>
      <div class="card-info">
        <el-rate
          :model-value="restaurant.avg_rating || 0"
          disabled
          show-score
          score-template="{value}"
          size="small"
        />
      </div>
      <div class="card-meta">
        <span class="meta-cuisine">{{ restaurant.cuisine_type }}</span>
        <span class="meta-price">
          <span v-if="restaurant.price_level">
            {{ '¥'.repeat(restaurant.price_level) }}
          </span>
        </span>
        <span class="meta-sales" v-if="restaurant.sales_count">
          月售 {{ restaurant.sales_count > 999 ? (restaurant.sales_count / 1000).toFixed(1) + 'k' : restaurant.sales_count }}
        </span>
      </div>
    </div>
  </el-card>
</template>

<script setup>
import { computed } from 'vue'
import { Shop } from '@element-plus/icons-vue'

const props = defineProps({
  restaurant: {
    type: Object,
    required: true
  }
})

defineEmits(['click'])

const tagList = computed(() => {
  if (!props.restaurant.tags) return []
  return props.restaurant.tags.split(',').filter(Boolean)
})

const cuisineRestaurantMap = {
  '火锅': 'restaurant_hot_pot',
  '川菜': 'restaurant_sichuan',
  '粤菜': 'restaurant_cantonese',
  '日料': 'restaurant_japanese',
  '西餐': 'restaurant_western',
  '烧烤': 'restaurant_bbq',
  '快餐': 'restaurant_fast_casual',
  '饮品': 'restaurant_beverages',
  '湘菜': 'restaurant_hunan',
  '韩餐': 'restaurant_korean',
  '西北菜': 'restaurant_northwestern',
  '本帮菜': 'restaurant_shanghai',
  '上海菜': 'restaurant_shanghai',
}

const defaultImage = computed(() => {
  const cuisine = props.restaurant.cuisine_type || ''
  const mapped = cuisineRestaurantMap[cuisine]
  if (!mapped) return null
  const num = String(Math.floor(Math.random() * 3) + 1).padStart(2, '0')
  return `/img/restaurant/${mapped}_${num}.png`
})
</script>

<style scoped>
.restaurant-card {
  cursor: pointer;
  border-radius: 8px;
  overflow: hidden;
  transition: transform 0.2s;
}

.restaurant-card:hover {
  transform: translateY(-4px);
}

.card-image {
  position: relative;
  height: 160px;
  overflow: hidden;
}

.card-img {
  width: 100%;
  height: 100%;
}

.img-placeholder {
  width: 100%;
  height: 100%;
  background: #ecf0f1;
  display: flex;
  align-items: center;
  justify-content: center;
  color: #bdc3c7;
}

.card-tags {
  position: absolute;
  top: 8px;
  left: 8px;
  display: flex;
  gap: 4px;
}

.card-tag {
  background: rgba(230, 126, 34, 0.85) !important;
  border: none !important;
  color: #fff !important;
}

.card-body {
  padding: 12px;
}

.card-name {
  margin: 0 0 6px;
  font-size: 16px;
  font-weight: 600;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.card-info {
  margin-bottom: 6px;
}

.card-meta {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  color: #7f8c8d;
}

.meta-cuisine {
  background: #fef3e2;
  color: #e67e22;
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 12px;
}

.meta-price {
  color: #e74c3c;
  font-weight: 600;
}
</style>
