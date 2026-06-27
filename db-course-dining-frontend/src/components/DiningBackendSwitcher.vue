<!-- components/DiningBackendSwitcher.vue -->
<template>
  <el-popover placement="bottom" :width="380" trigger="click">
    <template #reference>
      <div class="switcher-trigger">
        <el-icon><Setting /></el-icon>
        <span>默认后端</span>
        <el-icon><ArrowDown /></el-icon>
      </div>
    </template>
    <div class="switcher-panel">
      <div class="panel-title">默认后端（控制数据生成器等无 header 流量）</div>
      <div class="dim-row" v-for="(opt, key) in DIM_OPTIONS" :key="key">
        <span class="dim-label">{{ opt.label }}</span>
        <select v-model="localDefaults[key]" @change="change(key)">
          <option :value="opt.fast.value">⚡ {{ opt.fast.label }}</option>
          <option :value="opt.slow.value">🐢 {{ opt.slow.label }}</option>
        </select>
      </div>
      <div class="panel-footer">改这里只影响<strong>不带 header 的默认流量</strong>（如压测），不影响你本次会话</div>
    </div>
  </el-popover>
</template>

<script setup>
import { reactive, onMounted } from 'vue'
import { Setting, ArrowDown } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import { useStorageConfigStore } from '@/stores/storageConfig'
const store = useStorageConfigStore()
const DIM_OPTIONS = store.DIM_OPTIONS
const localDefaults = reactive({ ...store.defaults })
onMounted(() => store.loadDefaults().then(() => Object.assign(localDefaults, store.defaults)))
async function change(dim) {
  try {
    await store.setDefault(dim, localDefaults[dim])
    ElMessage.success(`${DIM_OPTIONS[dim].label} 默认已改为 ${localDefaults[dim]}`)
  } catch (e) { ElMessage.error('切换失败'); localDefaults[dim] = store.defaults[dim] }
}
</script>

<style scoped>
.switcher-trigger { display: flex; align-items: center; gap: 4px; cursor: pointer; color: #606266; }
.switcher-panel .dim-row { display: flex; align-items: center; justify-content: space-between; margin: 12px 0; }
.dim-label { font-weight: 600; }
.panel-footer { margin-top: 12px; font-size: 12px; color: #909399; border-top: 1px solid #ebeef5; padding-top: 8px; }
</style>
