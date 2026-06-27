<!-- components/SelectBackend.vue -->
<template>
  <div class="select-backend">
    <h2>选择本次后端实现</h2>
    <p class="hint">每次进入都需要确认。选择后所有请求带对应 header（公共演示）。</p>
    <div class="dim-list">
      <div class="dim-row" v-for="(opt, key) in DIM_OPTIONS" :key="key">
        <span class="dim-label">{{ opt.label }}</span>
        <button :class="['side-btn', {active: picked[key]===opt.fast.value}]"
                @click="picked[key]=opt.fast.value">⚡ {{ opt.fast.label }}</button>
        <button :class="['side-btn', {active: picked[key]===opt.slow.value}]"
                @click="picked[key]=opt.slow.value">🐢 {{ opt.slow.label }}</button>
      </div>
    </div>
    <el-button type="primary" @click="confirm">确认进入主界面</el-button>
  </div>
</template>

<script setup>
import { reactive } from 'vue'
import { useRouter } from 'vue-router'
import { useStorageConfigStore } from '@/stores/storageConfig'
const router = useRouter()
const store = useStorageConfigStore()
const DIM_OPTIONS = store.DIM_OPTIONS
// 默认填上次选择（store.last，App.vue onMounted 已 resetSession 清空 session）或公共默认
const last = store.last
const picked = reactive(last
  ? { ...last }
  : { dining: store.defaults.dining, crowd: store.defaults.crowd, graph: store.defaults.graph, ad: store.defaults.ad })
function confirm() {
  store.confirmSession(picked)
  router.replace('/')
}
</script>

<style scoped>
.select-backend { max-width: 520px; margin: 60px auto; padding: 24px; }
.dim-row { display: flex; align-items: center; gap: 12px; margin: 16px 0; }
.dim-label { width: 110px; font-weight: 600; }
.side-btn { padding: 8px 16px; border: 1px solid #dcdfe6; border-radius: 6px; background: #fff; cursor: pointer; }
.side-btn.active { border-color: #409eff; color: #409eff; background: #ecf5ff; }
.hint { color: #909399; font-size: 13px; }
</style>
