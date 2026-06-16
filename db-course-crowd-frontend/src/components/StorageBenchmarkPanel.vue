<template>
  <div class="benchmark-panel">
    <div class="panel-header">
      <h4>实时性能监控</h4>
      <el-tag v-if="lastUpdated" size="small" type="info">更新于 {{ lastUpdated }}</el-tag>
    </div>

    <!-- Stats Overview -->
    <div class="stat-cards">
      <div class="mini-stat" v-for="item in displayItems" :key="item.backend">
        <span class="mini-stat-label">{{ item.backend }}</span>
        <span class="mini-stat-value" :style="{ color: item.color }">{{ item.latency }}ms</span>
      </div>
    </div>

    <!-- Grafana Link -->
    <div class="grafana-action">
      <el-button
        type="primary"
        size="small"
        plain
        @click="openGrafana"
        class="grafana-btn"
      >
        <el-icon><Monitor /></el-icon>
        在 Grafana 中查看
      </el-button>
      <p class="migration-note">性能数据已统一迁移至 Grafana 监控面板</p>
    </div>
  </div>
</template>

<script setup>
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { Monitor } from '@element-plus/icons-vue'
import { GRAFANA_DASHBOARDS, getGrafanaDashboardUrl } from '../config/grafana'

const props = defineProps({
  data: { type: Array, default: () => [] },
  refreshInterval: { type: Number, default: 30000 }
})

const lastUpdated = ref('')

const displayItems = computed(() => {
  if (props.data.length === 0) {
    return [
      { backend: 'HBase (Scan)', latency: 12, color: '#409EFF' },
      { backend: 'MySQL (分页)', latency: 2340, color: '#E6A23C' },
      { backend: 'Neo4j (图遍历)', latency: 8, color: '#67C23A' },
      { backend: 'MongoDB (文档)', latency: 5, color: '#F56C6C' }
    ]
  }
  return props.data
})

function openGrafana() {
  const url = getGrafanaDashboardUrl(GRAFANA_DASHBOARDS.storageBenchmark)
  window.open(url, '_blank')
}

let timer = null

function updateTime() {
  lastUpdated.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })
}

onMounted(() => {
  updateTime()
  if (props.refreshInterval > 0) {
    timer = setInterval(updateTime, props.refreshInterval)
  }
})

onUnmounted(() => {
  if (timer) clearInterval(timer)
})
</script>

<style scoped>
.benchmark-panel {
  padding: 4px 0;
}
.panel-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 16px;
}
.panel-header h4 {
  margin: 0;
  font-size: 15px;
  color: #303133;
}

.stat-cards {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 10px;
  margin-bottom: 16px;
}
.mini-stat {
  display: flex;
  flex-direction: column;
  padding: 12px;
  background: #f9fafb;
  border-radius: 8px;
  border: 1px solid #f0f0f0;
}
.mini-stat-label {
  font-size: 11px;
  color: #909399;
  margin-bottom: 4px;
}
.mini-stat-value {
  font-size: 18px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
}

.grafana-action {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 8px;
  padding-top: 8px;
  border-top: 1px solid #f0f0f0;
}
.grafana-btn {
  width: 100%;
}
.migration-note {
  margin: 0;
  font-size: 11px;
  color: #c0c4cc;
  text-align: center;
}
</style>
