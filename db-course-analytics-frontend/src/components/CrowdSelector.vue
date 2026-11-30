<template>
  <div>
    <el-input
      :model-value="selectedName"
      :placeholder="placeholder"
      readonly
      @click="dialogVisible = true"
      class="selector-input"
    >
      <template #prefix>
        <el-icon><User /></el-icon>
      </template>
      <template #suffix>
        <el-icon class="selector-arrow"><ArrowDown /></el-icon>
      </template>
    </el-input>

    <el-dialog
      v-model="dialogVisible"
      title="选择人群包"
      width="680px"
      :close-on-click-modal="false"
      top="8vh"
    >
      <el-input
        v-model="searchKeyword"
        placeholder="搜索人群包名称..."
        clearable
        class="search-input"
        @input="handleSearch"
      >
        <template #prefix>
          <el-icon><Search /></el-icon>
        </template>
      </el-input>

      <el-table
        :data="filteredCrowds"
        highlight-current-row
        @row-click="handleRowClick"
        style="margin-top: 12px"
        height="360px"
      >
        <el-table-column label="人群包名称" prop="name" min-width="180">
          <template #default="{ row }">
            <div class="crowd-name">{{ row.name }}</div>
          </template>
        </el-table-column>
        <el-table-column label="用户量" prop="user_count" width="130" align="right">
          <template #default="{ row }">
            <el-tag size="small" type="primary" effect="plain">
              {{ (row.user_count / 10000).toFixed(0) + '万' }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="标签" min-width="200">
          <template #default="{ row }">
            <div class="tag-group">
              <el-tag
                v-if="row.tags"
                v-for="tag in row.tags"
                :key="tag"
                size="small"
                effect="plain"
                :type="tagType(tag)"
              >
                {{ tag }}
              </el-tag>
              <el-tag
                v-else-if="row.dimensions"
                v-for="(v, k) in row.dimensions"
                :key="k"
                size="small"
                effect="plain"
                :type="tagType(v)"
              >
                {{ k }}:{{ v }}
              </el-tag>
            </div>
          </template>
        </el-table-column>
        <el-table-column label="存储" width="80" align="center">
          <template #default="{ row }">
            <el-tag size="small" :type="row.storage_type === 'hbase' ? 'success' : 'warning'">
              {{ row.storage_type?.toUpperCase() }}
            </el-tag>
          </template>
        </el-table-column>
      </el-table>

      <template #footer>
        <el-button @click="dialogVisible = false">取消</el-button>
        <el-button type="primary" @click="confirmSelect" :disabled="!selectedCrowd">确认选择</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, watch } from 'vue'
import { User, ArrowDown, Search } from '@element-plus/icons-vue'
import { useCrowdStore } from '../stores/crowd'

const props = defineProps({
  modelValue: { type: Object, default: null },
  placeholder: { type: String, default: '请选择人群包' }
})

const emit = defineEmits(['update:modelValue'])

const crowdStore = useCrowdStore()
const dialogVisible = ref(false)
const searchKeyword = ref('')
const selectedCrowd = ref(props.modelValue)

watch(() => props.modelValue, (val) => {
  selectedCrowd.value = val
}, { immediate: true })

const selectedName = computed(() => props.modelValue?.name || '')

const filteredCrowds = computed(() => {
  if (!searchKeyword.value) return crowdStore.crowds
  const kw = searchKeyword.value.toLowerCase()
  return crowdStore.crowds.filter(c =>
    c.name.toLowerCase().includes(kw) ||
    c.crowd_id.toLowerCase().includes(kw)
  )
})

function tagType(val) {
  const types = ['', 'success', 'warning', 'info', 'danger']
  const map = {
    dinner: 'warning',
    spicy: 'danger',
    latenight: 'info',
    family: 'success',
    business: 'warning',
    sweet: 'danger',
    breakfast: 'info',
    afternoon: 'warning',
    hotpot: 'danger',
    japanese: 'success',
    fitness: 'success',
    light: 'success',
    solo: 'info',
    high: 'danger'
  }
  return map[String(val).toLowerCase()] || ''
}

function handleRowClick(row) {
  selectedCrowd.value = row
}

function confirmSelect() {
  if (selectedCrowd.value) {
    emit('update:modelValue', selectedCrowd.value)
  }
  dialogVisible.value = false
}

function handleSearch() {
  // filtering is reactive via computed
}

onMounted(() => {
  if (crowdStore.crowds.length === 0) {
    crowdStore.fetchList()
  }
})
</script>

<style scoped>
.selector-input {
  cursor: pointer;
}
.selector-arrow {
  transition: transform 0.2s;
}
.search-input {
  margin-bottom: 4px;
}
.crowd-name {
  font-weight: 500;
  color: #303133;
}
.tag-group {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
}
</style>
