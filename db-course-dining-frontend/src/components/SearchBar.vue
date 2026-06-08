<template>
  <div class="search-bar">
    <el-input
      v-model="keyword"
      :placeholder="placeholder"
      prefix-icon="Search"
      clearable
      size="large"
      class="search-input"
      @keyup.enter="handleSearch"
    >
      <template #append>
        <el-button @click="handleSearch">
          <el-icon><Search /></el-icon>
        </el-button>
      </template>
    </el-input>
  </div>
</template>

<script setup>
import { ref } from 'vue'
import { Search } from '@element-plus/icons-vue'

const props = defineProps({
  modelValue: { type: String, default: '' },
  placeholder: { type: String, default: '搜索餐厅或美食' }
})

const emit = defineEmits(['update:modelValue', 'search'])

const keyword = ref(props.modelValue)

function handleSearch() {
  emit('update:modelValue', keyword.value)
  if (keyword.value.trim()) {
    emit('search', keyword.value.trim())
  }
}
</script>

<style scoped>
.search-bar {
  width: 100%;
}

.search-input :deep(.el-input__wrapper) {
  border-radius: 22px 0 0 22px;
}

.search-input :deep(.el-input-group__append) {
  border-radius: 0 22px 22px 0;
}
</style>
