<template>
  <div class="order-item-row">
    <el-image
      v-if="item.image_url"
      :src="item.image_url"
      fit="cover"
      class="item-thumbnail"
    >
      <template #error>
        <div class="item-thumb-placeholder" />
      </template>
    </el-image>
    <div class="item-thumb-placeholder" v-else />
    <div class="item-dish">
      <span class="dish-name" :title="item.dish_name">{{ item.dish_name }}</span>
      <span class="dish-spec" v-if="item.spec_desc">({{ item.spec_desc }})</span>
    </div>
    <div class="item-price">¥{{ item.unit_price || item.price }}</div>
    <div class="item-qty">x{{ item.quantity }}</div>
    <div class="item-subtotal">¥{{ ((item.unit_price || item.price) * item.quantity).toFixed(2) }}</div>
    <div class="item-actions" v-if="showActions">
      <el-button type="primary" text :icon="Plus" circle size="small" @click="$emit('add', item)" />
      <el-button type="danger" text :icon="Remove" circle size="small" @click="$emit('remove', item)" />
    </div>
  </div>
</template>

<script setup>
import { Plus, Remove } from '@element-plus/icons-vue'

defineProps({
  item: { type: Object, required: true },
  showActions: { type: Boolean, default: false }
})

defineEmits(['add', 'remove'])
</script>

<style scoped>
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

.item-dish {
  flex: 1;
  min-width: 0;
}

.item-thumbnail,
.item-thumb-placeholder {
  width: 60px;
  height: 60px;
  border-radius: 6px;
  flex-shrink: 0;
}

.item-thumb-placeholder {
  background: #f0f0f0;
}

.dish-name {
  font-size: 14px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  max-width: 200px;
  display: inline-block;
  vertical-align: bottom;
}

.dish-spec {
  font-size: 12px;
  color: #95a5a6;
}

.item-price,
.item-qty,
.item-subtotal {
  font-size: 14px;
  color: #2c3e50;
  text-align: center;
  min-width: 60px;
}

.item-subtotal {
  color: #e74c3c;
  font-weight: 600;
  min-width: 80px;
}

.item-actions {
  display: flex;
  gap: 4px;
  min-width: 70px;
  justify-content: flex-end;
}
</style>
