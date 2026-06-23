<template>
  <div class="cuisine-nav">
    <div
      v-for="item in displayCuisines"
      :key="item.key"
      class="cuisine-item"
      :class="{ active: active === item.key }"
      @click="handleClick(item.key)"
    >
      <div class="cuisine-icon">{{ item.icon }}</div>
      <div class="cuisine-name">{{ item.label }}</div>
    </div>
  </div>
</template>

<script setup>
import { computed } from 'vue'

const CUISINE_ICONS = {
  '火锅': '🍲',
  '川菜': '🌶️',
  '湘菜': '🔥',
  '粤菜': '🥟',
  '本帮菜': '🦀',
  '日料': '🍣',
  '韩餐': '🍖',
  '西餐': '🥩',
  '烧烤': '🍢',
  '西北菜': '🐑',
  '快餐': '🍔',
  '麻辣烫': '🍜',
  '浙菜': '🥢',
  '鲁菜': '🫕',
  '闽菜': '🍲',
  '徽菜': '🥘'
}

const props = defineProps({
  active: { type: String, default: '' },
  cuisines: {
    type: Array,
    default: () => [
      { key: '', label: '全部', icon: '🍽️' },
      { key: '火锅', label: '火锅', icon: '🍲' },
      { key: '川菜', label: '川菜', icon: '🌶️' },
      { key: '湘菜', label: '湘菜', icon: '🔥' },
      { key: '粤菜', label: '粤菜', icon: '🥟' },
      { key: '本帮菜', label: '本帮菜', icon: '🦀' },
      { key: '日料', label: '日料', icon: '🍣' },
      { key: '韩餐', label: '韩餐', icon: '🍖' },
      { key: '西餐', label: '西餐', icon: '🥩' },
      { key: '烧烤', label: '烧烤', icon: '🍢' },
      { key: '西北菜', label: '西北菜', icon: '🐑' },
      { key: '快餐', label: '快餐', icon: '🍔' }
    ]
  }
})

const emit = defineEmits(['select'])

const displayCuisines = computed(() => {
  if (props.cuisines && props.cuisines.length > 0) {
    const allItem = { key: '', label: '全部', icon: '🍽️' }
    const items = props.cuisines.map(c => ({
      key: c.key || c,
      label: c.label || c.key || c,
      icon: CUISINE_ICONS[c.key || c] || '🍽️'
    }))
    return [allItem, ...items]
  }
  // Fallback to default prop values
  return [
    { key: '', label: '全部', icon: '🍽️' },
    { key: '火锅', label: '火锅', icon: '🍲' },
    { key: '川菜', label: '川菜', icon: '🌶️' },
    { key: '湘菜', label: '湘菜', icon: '🔥' },
    { key: '粤菜', label: '粤菜', icon: '🥟' },
    { key: '本帮菜', label: '本帮菜', icon: '🦀' },
    { key: '日料', label: '日料', icon: '🍣' },
    { key: '韩餐', label: '韩餐', icon: '🍖' },
    { key: '西餐', label: '西餐', icon: '🥩' },
    { key: '烧烤', label: '烧烤', icon: '🍢' },
    { key: '西北菜', label: '西北菜', icon: '🐑' },
    { key: '快餐', label: '快餐', icon: '🍔' }
  ]
})

function handleClick(key) {
  emit('select', key)
}
</script>

<style scoped>
.cuisine-nav {
  display: flex;
  gap: 8px;
  overflow-x: auto;
  padding: 4px 0;
}

.cuisine-item {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 4px;
  padding: 10px 16px;
  border-radius: 12px;
  cursor: pointer;
  transition: all 0.2s;
  background: #fff;
  min-width: 70px;
  border: 1px solid #eee;
}

.cuisine-item:hover {
  background: #fef3e2;
  border-color: #e67e22;
}

.cuisine-item.active {
  background: #e67e22;
  color: #fff;
  border-color: #e67e22;
}

.cuisine-icon {
  font-size: 24px;
}

.cuisine-name {
  font-size: 13px;
  font-weight: 500;
  white-space: nowrap;
}
</style>
