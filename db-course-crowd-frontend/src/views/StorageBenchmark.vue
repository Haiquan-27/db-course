<template>
  <div class="benchmark-page">
    <div class="page-header">
      <h2>存储性能对比实验</h2>
      <p class="page-desc">对比不同存储后端在人群包查询场景下的延迟表现</p>
    </div>

    <!-- Grafana Quick-Access Cards -->
    <el-row :gutter="12" class="grafana-cards-row">
      <el-col :span="8" v-for="dash in grafanaDashboards" :key="dash.uid">
        <el-card
          shadow="never"
          class="grafana-card"
          :class="{ 'grafana-card-active': dash.uid === activeDashboard?.uid }"
          @click="openDashboard(dash)"
        >
          <div class="grafana-card-content">
            <el-icon :size="20" class="grafana-card-icon"><Monitor /></el-icon>
            <span class="grafana-card-title">{{ dash.title }}</span>
            <el-tag size="small" effect="plain" class="grafana-card-tag">Grafana</el-tag>
          </div>
        </el-card>
      </el-col>
    </el-row>

    <!-- Test Controls -->
    <el-card shadow="never" class="control-card">
      <el-form :inline="true" :model="form" size="large">
        <el-form-item label="人群包ID">
          <el-select
            v-model="form.crowdId"
            placeholder="请选择人群包"
            filterable
            style="width:360px"
            @change="handleSelectChange"
          >
            <el-option
              v-for="c in crowdStore.crowds"
              :key="c.crowd_id"
              :label="`${c.name} (${(c.user_count/10000).toFixed(0)}万)`"
              :value="c.crowd_id"
            />
          </el-select>
        </el-form-item>
        <el-form-item>
          <el-button
            type="primary"
            :loading="benchmarkStore.loading"
            @click="runTest"
            size="large"
          >
            <el-icon><TrendCharts /></el-icon>
            开始测试
          </el-button>
        </el-form-item>
      </el-form>
    </el-card>

    <!-- Summary Banner (speedup ratios from benchmark) -->
    <el-card shadow="never" class="summary-card" v-if="benchmarkStore.summary">
      <div class="summary-content">
        <div class="summary-item" v-for="(val, key) in benchmarkStore.summary" :key="key">
          <span class="summary-label">{{ summaryLabel(key) }}</span>
          <span class="summary-value">{{ val }}</span>
        </div>
      </div>
    </el-card>

    <!-- Benchmark Result Summary -->
    <el-card shadow="never" class="result-summary-card" v-if="benchmarkStore.results.length > 0">
      <template #header>
        <div class="result-header">
          <span>测试完成</span>
          <el-tag size="small" type="success" v-if="!benchmarkStore.loading">
            共 {{ benchmarkStore.results.length }} 条记录
          </el-tag>
        </div>
      </template>
      <el-row :gutter="16">
        <el-col :span="8">
          <div class="stat-box">
            <span class="stat-box-label">参与对比的后端</span>
            <span class="stat-box-value">{{ backendCount }}</span>
          </div>
        </el-col>
        <el-col :span="8">
          <div class="stat-box">
            <span class="stat-box-label">最佳性能</span>
            <span class="stat-box-value best-performer">{{ bestPerformer }}</span>
          </div>
        </el-col>
        <el-col :span="8">
          <div class="stat-box">
            <span class="stat-box-label">最快 / 最慢 倍率</span>
            <span class="stat-box-value speedup-ratio">{{ fastestSlowestRatio }}</span>
          </div>
        </el-col>
      </el-row>
    </el-card>

    <!-- Grafana Panel Launcher -->
    <el-card shadow="never" class="grafana-launcher-card" v-if="benchmarkStore.results.length > 0">
      <div class="launcher-content">
        <div class="launcher-text">
          <h3>完整性能面板</h3>
          <p>查看所有后端的详细延迟分布、吞吐量对比及历史趋势</p>
        </div>
        <el-button
          type="primary"
          size="large"
          @click="openDashboard(grafanaDashboards[1])"
          class="launcher-btn"
        >
          <el-icon><Monitor /></el-icon>
          在 Grafana 查看完整性能面板
        </el-button>
      </div>
      <div class="embed-toggle">
        <el-button
          text
          size="small"
          @click="showEmbed = !showEmbed"
        >
          {{ showEmbed ? '收起' : '展开' }}内嵌面板
          <el-icon><ArrowDown v-if="!showEmbed" /><ArrowUp v-else /></el-icon>
        </el-button>
      </div>
      <div v-if="showEmbed" class="grafana-embed">
        <iframe
          :src="embedUrl"
          frameborder="0"
          width="100%"
          height="500"
        />
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { ref, reactive, computed, onMounted } from 'vue'
import { TrendCharts, Monitor, ArrowDown, ArrowUp } from '@element-plus/icons-vue'
import { useBenchmarkStore } from '../stores/benchmark'
import { useCrowdStore } from '../stores/crowd'
import { ElMessage } from 'element-plus'
import { GRAFANA_DASHBOARDS, getGrafanaDashboardUrl } from '../config/grafana'

const benchmarkStore = useBenchmarkStore()
const crowdStore = useCrowdStore()

const showEmbed = ref(false)
const activeDashboard = ref(null)

const form = reactive({
  crowdId: ''
})

const grafanaDashboards = [
  GRAFANA_DASHBOARDS.realtimeOverview,
  GRAFANA_DASHBOARDS.storageBenchmark,
  GRAFANA_DASHBOARDS.pipelineMonitor
]

function handleSelectChange(val) {
  form.crowdId = val
}

async function runTest() {
  if (!form.crowdId) {
    ElMessage.warning('请先选择一个人群包')
    return
  }
  activeDashboard.value = GRAFANA_DASHBOARDS.storageBenchmark
  try {
    await benchmarkStore.run(form.crowdId)
    if (benchmarkStore.results.length > 0) {
      ElMessage.success('性能测试完成！')
    }
  } catch (e) {
    ElMessage.error('性能测试失败，请检查后端服务是否正常')
  }
}

function openDashboard(dash) {
  activeDashboard.value = dash
  window.open(getGrafanaDashboardUrl(dash), '_blank')
}

const embedUrl = computed(() => {
  return getGrafanaDashboardUrl(GRAFANA_DASHBOARDS.storageBenchmark, {
    kiosk: 'tv',
    refresh: '10s'
  })
})

function summaryLabel(key) {
  const map = {
    hbase_vs_mysql_speedup: 'HBase 比 MySQL',
    neo4j_vs_mysql_graph: 'Neo4j 比 MySQL 图遍历',
    mongo_vs_mysql_json: 'MongoDB 比 MySQL JSON'
  }
  return map[key] || key
}

// Summary stats computed from results
const backendCount = computed(() => {
  const backends = new Set(benchmarkStore.results.map(r => r.backend))
  return backends.size + ' 个'
})

const bestPerformer = computed(() => {
  if (benchmarkStore.results.length === 0) return '-'
  const groups = {}
  benchmarkStore.results.forEach(r => {
    if (!groups[r.backend]) groups[r.backend] = []
    groups[r.backend].push(r.latency_ms)
  })
  let best = ''
  let bestAvg = Infinity
  for (const [backend, latencies] of Object.entries(groups)) {
    const avg = latencies.reduce((a, b) => a + b, 0) / latencies.length
    if (avg < bestAvg) {
      bestAvg = avg
      best = backend
    }
  }
  return best + ' (' + Math.round(bestAvg) + 'ms)'
})

const fastestSlowestRatio = computed(() => {
  if (benchmarkStore.results.length === 0) return '-'
  const groups = {}
  benchmarkStore.results.forEach(r => {
    if (!groups[r.backend]) groups[r.backend] = []
    groups[r.backend].push(r.latency_ms)
  })
  let min = Infinity
  let max = 0
  for (const latencies of Object.values(groups)) {
    const avg = latencies.reduce((a, b) => a + b, 0) / latencies.length
    if (avg < min) min = avg
    if (avg > max) max = avg
  }
  if (max === 0) return '-'
  return (max / min).toFixed(1) + 'x'
})

onMounted(() => {
  if (crowdStore.crowds.length === 0) {
    crowdStore.fetchList()
  }
})
</script>

<style scoped>
.benchmark-page {
  max-width: 1200px;
}
.page-header {
  margin-bottom: 20px;
}
.page-header h2 {
  margin: 0 0 4px;
  font-size: 22px;
  color: #303133;
}
.page-desc {
  margin: 0;
  font-size: 14px;
  color: #909399;
}

/* Grafana quick-access cards */
.grafana-cards-row {
  margin-bottom: 16px;
}
.grafana-card {
  border-radius: 8px;
  cursor: pointer;
  transition: all 0.25s ease;
  border-left: 3px solid transparent;
}
.grafana-card:hover {
  border-left-color: #409EFF;
  transform: translateY(-2px);
  box-shadow: 0 4px 12px rgba(0,0,0,0.06);
}
.grafana-card-active {
  border-left-color: #409EFF !important;
  background: linear-gradient(135deg, rgba(64,158,255,0.06), rgba(64,158,255,0.02));
}
.grafana-card-content {
  display: flex;
  align-items: center;
  gap: 8px;
}
.grafana-card-icon {
  color: #409EFF;
}
.grafana-card-title {
  font-size: 13px;
  font-weight: 600;
  color: #303133;
  flex: 1;
}
.grafana-card-tag {
  flex-shrink: 0;
}

.control-card {
  border-radius: 8px;
  margin-bottom: 16px;
}

/* Summary speedup banner */
.summary-card {
  border-radius: 8px;
  margin-bottom: 16px;
  background: linear-gradient(135deg, #667eea20, #764ba220);
}
.summary-content {
  display: flex;
  gap: 24px;
  flex-wrap: wrap;
}
.summary-item {
  display: flex;
  align-items: center;
  gap: 8px;
}
.summary-label {
  font-size: 14px;
  color: #606266;
}
.summary-value {
  font-size: 22px;
  font-weight: 800;
  color: #409EFF;
}

/* Benchmark result summary */
.result-summary-card {
  border-radius: 8px;
  margin-bottom: 16px;
}
.result-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.stat-box {
  display: flex;
  flex-direction: column;
  align-items: center;
  padding: 12px 0;
  text-align: center;
}
.stat-box-label {
  font-size: 13px;
  color: #909399;
  margin-bottom: 6px;
}
.stat-box-value {
  font-size: 20px;
  font-weight: 700;
  color: #303133;
}
.best-performer {
  color: #67C23A;
}
.speedup-ratio {
  color: #E6A23C;
}

/* Grafana launcher */
.grafana-launcher-card {
  border-radius: 8px;
  margin-bottom: 16px;
}
.launcher-content {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 24px;
}
.launcher-text h3 {
  margin: 0 0 4px;
  font-size: 16px;
  color: #303133;
}
.launcher-text p {
  margin: 0;
  font-size: 13px;
  color: #909399;
}
.launcher-btn {
  flex-shrink: 0;
}
.embed-toggle {
  margin-top: 12px;
  text-align: center;
}
.grafana-embed {
  margin-top: 8px;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid #e4e7ed;
}
.grafana-embed iframe {
  display: block;
}
</style>

<style>
.el-table .row-fast { background-color: rgba(103,194,58,0.04); }
.el-table .row-slow { background-color: rgba(245,108,108,0.04); }
</style>
