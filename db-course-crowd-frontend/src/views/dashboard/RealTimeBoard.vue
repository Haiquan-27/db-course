<template>
  <div class="dashboard">
    <!-- Auto-refresh indicator -->
    <div class="dashboard-header">
      <div>
        <h1 class="dashboard-title">实时数据看板</h1>
        <p class="dashboard-subtitle">人群包广告平台 · 今日实时数据</p>
      </div>
      <div class="header-controls">
        <div class="live-indicator">
          <span class="live-dot"></span>
          <span class="live-text">LIVE</span>
        </div>
        <span class="refresh-text">{{ autoRefresh }}s 后刷新</span>
        <el-button size="small" :icon="Refresh" circle @click="refreshAll" />
        <el-button
          size="small"
          plain
          @click="openGrafana"
          class="grafana-link-btn"
        >
          <el-icon><Monitor /></el-icon>
          Grafana
        </el-button>
      </div>
    </div>

    <!-- Stat Cards -->
    <el-row :gutter="16" class="stat-row">
      <el-col :xs="24" :sm="12" :md="6" v-for="card in statCards" :key="card.label">
        <StatCard
          :icon="card.icon"
          :label="card.label"
          :value="card.value"
          :change="card.change"
          :color="card.color"
        />
      </el-col>
    </el-row>

    <!-- Event Trend Chart -->
    <el-row :gutter="16" class="chart-row">
      <el-col :span="24">
        <el-card shadow="never" class="dash-card">
          <template #header>
            <div class="card-header">
              <span>近24小时事件趋势</span>
              <div class="card-legend">
                <span v-for="s in series" :key="s.name" class="legend-item">
                  <span class="legend-dot" :style="{ background: s.color }"></span>
                  {{ s.label }}
                </span>
              </div>
            </div>
          </template>
          <div class="chart-area">
            <EventTrendChart :data="eventTrendData" />
          </div>
        </el-card>
      </el-col>
    </el-row>

    <!-- Bottom Row: Crowd Distribution + Storage Benchmark -->
    <el-row :gutter="16" class="bottom-row">
      <el-col :xs="24" :md="14">
        <el-card shadow="never" class="dash-card">
          <template #header><span>Top 10 人群包</span></template>
          <div class="chart-area-sm">
            <CrowdDistChart :data="topCrowds" />
          </div>
        </el-card>
      </el-col>
      <el-col :xs="24" :md="10">
        <el-card shadow="never" class="dash-card">
          <template #header><span>存储性能对比</span></template>
          <div class="storage-area">
            <StorageBenchmarkPanel :data="storageData" :refresh-interval="30000" />
          </div>
        </el-card>
      </el-col>
    </el-row>

    <!-- Campaign Performance Table -->
    <el-row :gutter="16" class="table-row">
      <el-col :span="24">
        <el-card shadow="never" class="dash-card">
          <template #header><span>广告投放实时效果</span></template>
          <el-table :data="campaignStore.campaigns.slice(0, 5)" stripe size="small">
            <el-table-column label="广告名称" prop="title" min-width="140" />
            <el-table-column label="展示" prop="impressions" width="110" align="right">
              <template #default="{ row }"> {{ (row.impressions / 10000).toFixed(1) + '万' }} </template>
            </el-table-column>
            <el-table-column label="点击" prop="clicks" width="100" align="right">
              <template #default="{ row }"> {{ row.clicks.toLocaleString() }} </template>
            </el-table-column>
            <el-table-column label="CTR" prop="ctr" width="80" align="right">
              <template #default="{ row }"> <span class="ctr-highlight">{{ row.ctr.toFixed(2) }}%</span> </template>
            </el-table-column>
            <el-table-column label="消耗(元)" prop="spend" width="110" align="right">
              <template #default="{ row }"> {{ row.spend.toLocaleString() }} </template>
            </el-table-column>
            <el-table-column label="订单" width="80" align="right">
              <template #default="{ row }"> {{ Math.floor(row.clicks * 0.032) }} </template>
            </el-table-column>
            <el-table-column label="ROI" width="80" align="right">
              <template #default="{ row }"> {{ row.spend > 0 ? (row.clicks * 0.032 * 85 / row.spend).toFixed(1) : '0.0' }}x </template>
            </el-table-column>
          </el-table>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted, computed } from 'vue'
import { Refresh, Monitor } from '@element-plus/icons-vue'
import StatCard from '../../components/StatCard.vue'
import EventTrendChart from '../../components/EventTrendChart.vue'
import CrowdDistChart from '../../components/CrowdDistChart.vue'
import StorageBenchmarkPanel from '../../components/StorageBenchmarkPanel.vue'
import { useCampaignStore } from '../../stores/campaign'
import { GRAFANA_DASHBOARDS, getGrafanaDashboardUrl } from '../../config/grafana'

const campaignStore = useCampaignStore()

function openGrafana() {
  window.open(getGrafanaDashboardUrl(GRAFANA_DASHBOARDS.realtimeOverview), '_blank')
}

// Auto-refresh
const autoRefresh = ref(30)
let refreshTimer = null
let countdownTimer = null

function startAutoRefresh() {
  autoRefresh.value = 30
  countdownTimer = setInterval(() => {
    autoRefresh.value--
    if (autoRefresh.value <= 0) {
      refreshAll()
      autoRefresh.value = 30
    }
  }, 1000)
}

function refreshAll() {
  generateMockData()
  campaignStore.fetchList()
}

// Stat cards
const statCards = ref([])

const series = [
  { name: 'page_view', label: '页面浏览', color: '#409EFF' },
  { name: 'click', label: '点击', color: '#67C23A' },
  { name: 'search', label: '搜索', color: '#E6A23C' },
  { name: 'order', label: '下单', color: '#F56C6C' }
]

const eventTrendData = ref([])
const topCrowds = ref([])
const storageData = ref([])

function generateMockData() {
  // Stat cards with slight randomization
  const baseEvents = 98234567
  const baseDevices = 12340000
  const baseOnline = 2300000
  const baseCrowds = 156
  statCards.value = [
    { icon: 'DataBoard', label: '今日埋点事件', value: baseEvents + Math.floor(Math.random() * 500000), change: '+12.3%', color: '#409EFF' },
    { icon: 'Monitor', label: '活跃设备', value: baseDevices + Math.floor(Math.random() * 200000), change: '+5.2%', color: '#67C23A' },
    { icon: 'Connection', label: '在线设备', value: baseOnline + Math.floor((Math.random() - 0.5) * 50000), change: '+2.1%', color: '#E6A23C' },
    { icon: 'Collection', label: '人群包总数', value: baseCrowds, change: '+3', color: '#F56C6C' }
  ]

  // Event trend - 24 hours with realistic daily pattern
  eventTrendData.value = Array.from({ length: 24 }, (_, i) => {
    const lunchBoost = i >= 11 && i <= 13 ? 1.8 : 1
    const dinnerBoost = i >= 17 && i <= 21 ? 2.5 : 1
    const lateNightDrop = i >= 23 || i <= 5 ? 0.3 : 1
    const baseMultiplier = Math.max(lateNightDrop, Math.max(lunchBoost, dinnerBoost) * 0.7)

    const base = 150000 * baseMultiplier
    return {
      hour: `${String(i).padStart(2, '0')}:00`,
      page_view: Math.floor(base * (0.8 + Math.random() * 0.4)),
      click: Math.floor(base * (0.15 + Math.random() * 0.1)),
      search: Math.floor(base * (0.04 + Math.random() * 0.03)),
      order: Math.floor(base * (0.015 + Math.random() * 0.02))
    }
  })

  // Top 10 crowds
  topCrowds.value = [
    { name: '晚餐辣味人群', count: 3800000 },
    { name: '夜宵活跃用户', count: 2900000 },
    { name: '家庭聚餐人群', count: 2500000 },
    { name: '商务宴请人群', count: 2100000 },
    { name: '甜品偏好人群', count: 1800000 },
    { name: '早餐通勤族', count: 1650000 },
    { name: '下午茶人群', count: 1420000 },
    { name: '火锅深度爱好者', count: 1280000 },
    { name: '日料尝鲜人群', count: 980000 },
    { name: '健身轻食人群', count: 720000 }
  ]

  // Storage performance
  storageData.value = [
    { backend: 'HBase (Scan)', latency: 12 + Math.floor(Math.random() * 5), color: '#409EFF' },
    { backend: 'MySQL (分页)', latency: 2340 + Math.floor(Math.random() * 200), color: '#E6A23C' },
    { backend: 'Neo4j (图遍历)', latency: 8 + Math.floor(Math.random() * 3), color: '#67C23A' },
    { backend: 'MongoDB (文档)', latency: 5 + Math.floor(Math.random() * 2), color: '#F56C6C' }
  ]
}

onMounted(() => {
  generateMockData()
  campaignStore.fetchList()
  startAutoRefresh()
})

onUnmounted(() => {
  clearInterval(countdownTimer)
  clearInterval(refreshTimer)
})
</script>

<style scoped>
.dashboard {
  max-width: 1440px;
}
.dashboard-header {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  margin-bottom: 24px;
}
.dashboard-title {
  margin: 0;
  font-size: 26px;
  color: #303133;
  font-weight: 700;
}
.dashboard-subtitle {
  margin: 4px 0 0;
  font-size: 14px;
  color: #909399;
}
.header-controls {
  display: flex;
  align-items: center;
  gap: 12px;
}
.live-indicator {
  display: flex;
  align-items: center;
  gap: 6px;
  background: rgba(103,194,58,0.1);
  padding: 4px 12px;
  border-radius: 12px;
}
.live-dot {
  width: 8px;
  height: 8px;
  background: #67C23A;
  border-radius: 50%;
  animation: pulse 1.5s ease-in-out infinite;
}
@keyframes pulse {
  0%, 100% { opacity: 1; transform: scale(1); }
  50% { opacity: 0.5; transform: scale(0.8); }
}
.live-text {
  font-size: 11px;
  font-weight: 700;
  color: #67C23A;
  letter-spacing: 1px;
}
.refresh-text {
  font-size: 12px;
  color: #909399;
  font-variant-numeric: tabular-nums;
}
.stat-row {
  margin-bottom: 16px;
}
.chart-row {
  margin-bottom: 16px;
}
.bottom-row {
  margin-bottom: 16px;
}
.table-row {
  margin-bottom: 16px;
}
.dash-card {
  border-radius: 10px;
  margin-bottom: 0;
}
.card-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.card-legend {
  display: flex;
  gap: 12px;
}
.legend-item {
  display: flex;
  align-items: center;
  gap: 4px;
  font-size: 12px;
  color: #909399;
}
.legend-dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
}
.chart-area {
  height: 340px;
}
.chart-area-sm {
  height: 350px;
}
.storage-area {
  padding: 4px 8px;
  min-height: 300px;
}
.ctr-highlight {
  color: #67C23A;
  font-weight: 600;
}

.grafana-link-btn {
  margin-left: 4px;
}
</style>
