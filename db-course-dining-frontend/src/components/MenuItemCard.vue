<template>
  <el-card shadow="hover" class="menu-item-card" :body-style="{ padding: '12px' }">
    <div class="item-content">
      <div class="item-image">
        <el-image
          :src="item.image_url || defaultImage || '/img/dish/default.svg'"
          fit="cover"
          class="dish-img"
        >
          <template #error>
            <div class="dish-img-placeholder">
              <el-icon :size="28"><Bowl /></el-icon>
            </div>
          </template>
        </el-image>
      </div>
      <div class="item-info">
        <h4 class="item-name">{{ item.name }}</h4>
        <p class="item-desc" v-if="item.description">{{ item.description }}</p>
        <div class="item-tags" v-if="tagList.length">
          <el-tag
            v-for="t in tagList.slice(0, 3)"
            :key="t"
            size="small"
            :type="t === '招牌' ? 'danger' : 'info'"
            class="item-tag"
          >
            {{ t }}
          </el-tag>
        </div>
        <div class="item-sales" v-if="item.sales_count !== undefined">
          已售 {{ item.sales_count }}
        </div>
        <div class="item-bottom">
          <span class="item-price">
            <span class="price-symbol">¥</span>{{ item.price }}
          </span>
          <span class="item-original-price" v-if="item.original_price && item.original_price > item.price">
            ¥{{ item.original_price }}
          </span>
          <div class="item-actions">
            <el-button
              type="primary"
              plain
              :icon="Remove"
              circle
              @click.stop="$emit('remove', item)"
              v-if="count > 0"
            />
            <span class="item-count" v-if="count > 0">{{ count }}</span>
            <el-button
              type="primary"
              plain
              :icon="Plus"
              circle
              @click.stop="$emit('add', item)"
            />
          </div>
        </div>
      </div>
    </div>
  </el-card>
</template>

<script setup>
import { computed } from 'vue'
import { Plus, Remove, Bowl } from '@element-plus/icons-vue'

const props = defineProps({
  item: { type: Object, required: true },
  count: { type: Number, default: 0 }
})

defineEmits(['add', 'remove'])

const tagList = computed(() => {
  if (!props.item.tags) return []
  return props.item.tags.split(',').filter(Boolean)
})

const cuisineImageMap = {
  hotpot: 'hotpot',
  sichuan: 'sichuan',
  cantonese: 'cantonese',
  japanese: 'japanese',
  western: 'western',
  bbq: 'bbq',
  fastfood: 'fastfood',
  drinks: 'drinks',
}

const defaultImage = computed(() => {
  const cuisine = props.item.cuisine_tag || ''
  const mapped = cuisineImageMap[cuisine]
  if (!mapped) return null
  // 按 dish_id 稳定推导：以前用 Math.random()，同一张卡片每次重渲染都换图。
  // 20 是各菜系图片张数的安全下界（/img/dish/<cuisine>-01..20.jpg 都有）。
  const key = String(props.item.dish_id || props.item.name || cuisine)
  let h = 5381
  for (let i = 0; i < key.length; i++) {
    h = ((h << 5) + h + key.charCodeAt(i)) >>> 0
  }
  const num = String((h % 20) + 1).padStart(2, '0')
  return `/img/dish/${mapped}-${num}.jpg`
})
</script>

<style scoped>
.menu-item-card {
  border-radius: 8px;
  overflow: hidden;
}

.item-content {
  display: flex;
  gap: 12px;
}

.item-image {
  width: 90px;
  height: 90px;
  flex-shrink: 0;
}

.dish-img {
  width: 100%;
  height: 100%;
  border-radius: 6px;
}

.dish-img-placeholder {
  width: 100%;
  height: 100%;
  background: #f0f0f0;
  display: flex;
  align-items: center;
  justify-content: center;
  color: #bbb;
  border-radius: 6px;
}

.item-info {
  flex: 1;
  min-width: 0;
}

.item-name {
  margin: 0 0 4px;
  font-size: 15px;
  font-weight: 600;
}

.item-desc {
  margin: 0 0 4px;
  font-size: 12px;
  color: #95a5a6;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.item-tags {
  display: flex;
  gap: 4px;
  margin-bottom: 4px;
  flex-wrap: wrap;
}

.item-tag {
  font-size: 11px;
}

.item-sales {
  font-size: 12px;
  color: #95a5a6;
  margin-bottom: 4px;
}

.item-bottom {
  display: flex;
  align-items: center;
  gap: 6px;
}

.item-price {
  font-size: 18px;
  font-weight: 700;
  color: #e74c3c;
}

.price-symbol {
  font-size: 12px;
}

.item-original-price {
  font-size: 12px;
  color: #95a5a6;
  text-decoration: line-through;
}

.item-actions {
  margin-left: auto;
  display: flex;
  align-items: center;
  gap: 4px;
}

.item-count {
  font-size: 14px;
  font-weight: 600;
  color: #e67e22;
  min-width: 20px;
  text-align: center;
}
</style>
