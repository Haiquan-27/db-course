<template>
  <div class="heatmap-board">
    <div class="heatmap-header">
      <div>
        <h1 class="heatmap-title">页面热力图</h1>
        <p class="heatmap-subtitle">用户点击行为可视化分析</p>
      </div>
      <div class="header-controls">
        <el-date-picker
          v-model="dateRange"
          type="daterange"
          range-separator="至"
          start-placeholder="开始日期"
          end-placeholder="结束日期"
          size="small"
          value-format="YYYY-MM-DD"
          :clearable="false"
          @change="onDateChange"
        />
        <el-button size="small" :icon="Refresh" circle @click="refreshAll" />
      </div>
    </div>

    <!-- Stat Cards -->
    <el-row :gutter="16" class="stat-row">
      <el-col :xs="24" :sm="12" :md="6" v-for="card in statCards" :key="card.label">
        <div class="mini-stat" :style="{ borderLeftColor: card.color }">
          <div class="mini-stat-value" :style="{ color: card.color }">{{ card.value }}</div>
          <div class="mini-stat-label">{{ card.label }}</div>
        </div>
      </el-col>
    </el-row>

    <!-- Page Selector + Heatmap -->
    <el-row :gutter="16">
      <el-col :xs="24" :md="18">
        <el-card shadow="never" class="heatmap-card">
          <template #header>
            <div class="card-header">
              <span>点击热力图</span>
              <div class="page-selector">
                <el-select
                  v-model="selectedPage"
                  placeholder="选择页面"
                  size="small"
                  filterable
                  @change="loadHeatmap"
                  style="width: 320px"
                >
                  <el-option
                    v-for="url in pageUrls"
                    :key="url"
                    :label="formatPageUrl(url)"
                    :value="url"
                  />
                </el-select>
              </div>
            </div>
          </template>
          <div v-if="!selectedPage" class="empty-hint">
            <el-empty description="请选择一个页面查看热力图" />
          </div>
          <div v-else-if="heatmapLoading" class="chart-area">
            <el-skeleton :rows="8" animated />
          </div>
          <div v-else-if="heatmapData.total_clicks === 0" class="empty-hint">
            <el-empty description="该页面暂无点击数据" />
          </div>
          <div v-else class="heatmap-container">
            <div class="heatmap-chart-wrapper">
              <VChart :option="heatmapOption" autoresize class="heatmap-chart" />
            </div>
            <div class="heatmap-legend">
              <span class="legend-label">点击密度</span>
              <div class="legend-bar">
                <div class="legend-gradient"></div>
              </div>
              <div class="legend-range">
                <span>低</span>
                <span>高</span>
              </div>
            </div>
          </div>
        </el-card>
      </el-col>

      <!-- Element Ranking -->
      <el-col :xs="24" :md="6">
        <el-card shadow="never" class="ranking-card">
          <template #header><span>点击元素排行</span></template>
          <div v-if="elementRanking.length === 0" class="empty-hint-sm">
            <el-empty description="暂无数据" :image-size="60" />
          </div>
          <div v-else class="ranking-list">
            <div
              v-for="(item, idx) in elementRanking.slice(0, 15)"
              :key="item.element"
              class="ranking-item"
            >
              <span class="ranking-index" :class="{ top: idx < 3 }">{{ idx + 1 }}</span>
              <span class="ranking-element" :title="item.element">{{ formatElement(item.element) }}</span>
              <span class="ranking-count">{{ item.clicks }}</span>
            </div>
          </div>
        </el-card>
      </el-col>
    </el-row>

    <!-- Page Stats Table -->
    <el-row :gutter="16" class="table-row">
      <el-col :span="24">
        <el-card shadow="never" class="dash-card">
          <template #header><span>页面统计排行</span></template>
          <el-table :data="pageStats" stripe size="small" v-loading="statsLoading">
            <el-table-column label="页面" prop="page_url" min-width="200">
              <template #default="{ row }">{{ formatPageUrl(row.page_url) }}</template>
            </el-table-column>
            <el-table-column label="总事件" prop="total_events" width="100" align="right">
              <template #default="{ row }">{{ formatNumber(row.total_events) }}</template>
            </el-table-column>
            <el-table-column label="PV" prop="page_views" width="90" align="right">
              <template #default="{ row }">{{ formatNumber(row.page_views) }}</template>
            </el-table-column>
            <el-table-column label="点击" prop="clicks" width="80" align="right">
              <template #default="{ row }">{{ formatNumber(row.clicks) }}</template>
            </el-table-column>
            <el-table-column label="UV" prop="unique_devices" width="80" align="right">
              <template #default="{ row }">{{ formatNumber(row.unique_devices) }}</template>
            </el-table-column>
            <el-table-column label="搜索" prop="searches" width="80" align="right">
              <template #default="{ row }">{{ formatNumber(row.searches) }}</template>
            </el-table-column>
            <el-table-column label="平均停留(ms)" prop="avg_duration_ms" width="120" align="right">
              <template #default="{ row }">{{ row.avg_duration_ms ? Math.round(row.avg_duration_ms) : '-' }}</template>
            </el-table-column>
          </el-table>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { ref, computed, onMounted } from 'vue'
import { Refresh } from '@element-plus/icons-vue'
import VChart from 'vue-echarts'
import { getHeatmapData, getOverviewStats, getPageStats, getPageUrls } from '../../api/heatmap'

const dateRange = ref([])
const selectedPage = ref('')
const pageUrls = ref([])
const heatmapData = ref({ total_clicks: 0, grid: [], grid_size: 20, max_count: 0, element_ranking: [], points: [] })
const heatmapLoading = ref(false)
const statsLoading = ref(false)
const pageStats = ref([])
const overviewStats = ref({})

// Format a Date as YYYY-MM-DD in LOCAL time. toISOString() converts to UTC first,
// which shifts the day backwards in UTC+8 timezones (e.g. 01:00 CST -> previous day).
function localDate(d) {
  const y = d.getFullYear()
  const m = String(d.getMonth() + 1).padStart(2, '0')
  const day = String(d.getDate()).padStart(2, '0')
  return `${y}-${m}-${day}`
}

// Default range: last 30 days through a few days ahead. The demo generator
// injects 3 days of data starting today, so ending at "today" hides it.
function defaultRange() {
  const now = new Date()
  const startDate = new Date(now)
  startDate.setDate(startDate.getDate() - 30)
  const endDate = new Date(now)
  endDate.setDate(endDate.getDate() + 7)
  return [localDate(startDate), localDate(endDate)]
}

dateRange.value = defaultRange()

const statCards = computed(() => {
  const o = overviewStats.value
  return [
    { label: '总事件', value: formatNumber(o.total_events || 0), color: '#409EFF' },
    { label: '页面浏览', value: formatNumber(o.page_views || 0), color: '#67C23A' },
    { label: '点击事件', value: formatNumber(o.clicks || 0), color: '#E6A23C' },
    { label: '平均停留(ms)', value: o.avg_duration_ms ? Math.round(o.avg_duration_ms) : '-', color: '#F56C6C' }
  ]
})

const elementRanking = computed(() => heatmapData.value.element_ranking || [])

const heatmapOption = computed(() => {
  const data = heatmapData.value
  if (!data.grid || data.grid.length === 0) return {}

  const gridSize = data.grid_size || 20

  // Build ECharts heatmap data: [x, y, value]
  const seriesData = data.grid.map(cell => [cell.x, gridSize - 1 - cell.y, cell.value])

  return {
    tooltip: {
      position: 'top',
      formatter: (params) => {
        const cell = params.data
        return `区域 (${cell[0]}, ${gridSize - 1 - cell[1]})<br/>点击数: ${cell[2]}`
      }
    },
    grid: {
      left: 40,
      right: 30,
      top: 10,
      bottom: 40
    },
    xAxis: {
      type: 'category',
      data: Array.from({ length: gridSize }, (_, i) => `${Math.round(i * 100 / gridSize)}%`),
      splitArea: { show: true },
      axisLabel: { fontSize: 10, color: '#909399', interval: 3 },
      axisTick: { show: false }
    },
    yAxis: {
      type: 'category',
      data: Array.from({ length: gridSize }, (_, i) => `${100 - Math.round(i * 100 / gridSize)}%`).reverse(),
      splitArea: { show: true },
      axisLabel: { fontSize: 10, color: '#909399', interval: 3 },
      axisTick: { show: false }
    },
    visualMap: {
      min: 0,
      max: data.max_count || 10,
      calculable: true,
      orient: 'horizontal',
      left: 'center',
      bottom: 0,
      inRange: {
        color: ['#ebedf0', '#9be9a8', '#40c463', '#30a14e', '#216e39']
      },
      textStyle: { fontSize: 11 }
    },
    series: [{
      type: 'heatmap',
      data: seriesData,
      emphasis: {
        itemStyle: {
          shadowBlur: 10,
          shadowColor: 'rgba(0, 0, 0, 0.5)'
        }
      },
      itemStyle: { borderColor: '#fff', borderWidth: 1 }
    }]
  }
})

function formatPageUrl(url) {
  if (!url) return ''
  try {
    const u = new URL(url)
    return u.pathname + u.search
  } catch {
    return url.replace(/^https?:\/\/[^/]+/, '')
  }
}

function formatElement(el) {
  if (!el) return 'unknown'
  if (el.length > 30) return el.substring(0, 30) + '...'
  return el
}

function formatNumber(n) {
  if (n == null) return '-'
  const num = Number(n)
  if (num >= 1e8) return (num / 1e8).toFixed(1) + '亿'
  if (num >= 1e4) return (num / 1e4).toFixed(1) + '万'
  return num.toLocaleString()
}

// 后端约定 endDate 是**开区间上界**（SQL 里是 dt < endDate），而日期选择器给的是包含式区间。
// 直接透传会让"选到今天"这一天凭空消失（历史 bug：区间末日的点击/事件永远统计不到，
// 只能靠把默认区间一路推到 today+7 来掩盖）。这里送上界的前一天。
function toExclusiveEnd(end) {
  const d = new Date(`${end}T00:00:00`)
  d.setDate(d.getDate() + 1)
  return localDate(d)
}

function getParams() {
  const [start, end] = dateRange.value.length === 2 ? dateRange.value : defaultRange()
  return { startDate: start, endDate: toExclusiveEnd(end) }
}

async function loadPageUrls() {
  try {
    const res = await getPageUrls(getParams())
    pageUrls.value = res.data || []
  } catch (e) {
    console.warn('Failed to load page URLs', e)
    pageUrls.value = []
  }
}

async function loadHeatmap() {
  if (!selectedPage.value) return
  heatmapLoading.value = true
  try {
    const params = { ...getParams(), pageUrl: selectedPage.value }
    const res = await getHeatmapData(params)
    heatmapData.value = res.data || { total_clicks: 0, grid: [], grid_size: 20, max_count: 0, element_ranking: [], points: [] }
  } catch (e) {
    console.warn('Failed to load heatmap data', e)
    heatmapData.value = { total_clicks: 0, grid: [], grid_size: 20, max_count: 0, element_ranking: [], points: [] }
  } finally {
    heatmapLoading.value = false
  }
}

async function loadOverviewStats() {
  try {
    const res = await getOverviewStats(getParams())
    overviewStats.value = res.data || {}
  } catch (e) {
    console.warn('Failed to load overview stats', e)
    overviewStats.value = {}
  }
}

async function loadPageStats() {
  statsLoading.value = true
  try {
    const res = await getPageStats(getParams())
    pageStats.value = res.data || []
  } catch (e) {
    console.warn('Failed to load page stats', e)
    pageStats.value = []
  } finally {
    statsLoading.value = false
  }
}

function onDateChange() {
  refreshAll()
}

async function refreshAll() {
  await Promise.all([loadPageUrls(), loadOverviewStats(), loadPageStats()])
  if (selectedPage.value) {
    await loadHeatmap()
  }
}

onMounted(() => {
  refreshAll()
})
</script>

<style scoped>
.heatmap-board {
  max-width: 1440px;
}
.heatmap-header {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  margin-bottom: 24px;
}
.heatmap-title {
  margin: 0;
  font-size: 26px;
  color: #303133;
  font-weight: 700;
}
.heatmap-subtitle {
  margin: 4px 0 0;
  font-size: 14px;
  color: #909399;
}
.header-controls {
  display: flex;
  align-items: center;
  gap: 12px;
}
.stat-row {
  margin-bottom: 16px;
}
.mini-stat {
  background: #fff;
  border-radius: 10px;
  padding: 16px 20px;
  border-left: 4px solid;
  box-shadow: 0 2px 12px rgba(0,0,0,0.04);
  margin-bottom: 0;
}
.mini-stat-value {
  font-size: 24px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
  line-height: 1.2;
}
.mini-stat-label {
  font-size: 13px;
  color: #909399;
  margin-top: 4px;
}
.heatmap-card {
  border-radius: 10px;
  margin-bottom: 16px;
}
.ranking-card {
  border-radius: 10px;
  margin-bottom: 16px;
}
.card-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.page-selector {
  display: flex;
  align-items: center;
  gap: 8px;
}
.empty-hint {
  padding: 60px 0;
  text-align: center;
}
.empty-hint-sm {
  padding: 20px 0;
}
.chart-area {
  min-height: 300px;
}
.heatmap-container {
  width: 100%;
}
.heatmap-chart-wrapper {
  height: 400px;
}
.heatmap-chart {
  width: 100%;
  height: 100%;
}
.heatmap-legend {
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 8px;
  margin-top: 12px;
}
.legend-label {
  font-size: 12px;
  color: #909399;
}
.legend-bar {
  width: 120px;
  height: 10px;
  border-radius: 5px;
  overflow: hidden;
}
.legend-gradient {
  width: 100%;
  height: 100%;
  background: linear-gradient(to right, #ebedf0, #9be9a8, #40c463, #30a14e, #216e39);
  border-radius: 5px;
}
.legend-range {
  display: flex;
  justify-content: space-between;
  width: 120px;
  font-size: 11px;
  color: #909399;
}
.ranking-list {
  max-height: 400px;
  overflow-y: auto;
}
.ranking-item {
  display: flex;
  align-items: center;
  padding: 8px 0;
  border-bottom: 1px solid #f2f3f5;
  gap: 8px;
}
.ranking-item:last-child {
  border-bottom: none;
}
.ranking-index {
  width: 22px;
  height: 22px;
  border-radius: 6px;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 12px;
  font-weight: 600;
  background: #f0f2f5;
  color: #909399;
  flex-shrink: 0;
}
.ranking-index.top {
  background: linear-gradient(135deg, #409EFF, #3375b9);
  color: #fff;
}
.ranking-element {
  flex: 1;
  font-size: 13px;
  color: #303133;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.ranking-count {
  font-size: 13px;
  font-weight: 600;
  color: #409EFF;
  font-variant-numeric: tabular-nums;
  flex-shrink: 0;
}
.table-row {
  margin-top: 0;
}
.dash-card {
  border-radius: 10px;
}
</style>
