<template>
  <div class="page">
    <el-card shadow="never" class="filter-card">
      <div class="filter-row">
        <span class="filter-label">投放位 / 页面区域</span>
        <el-select v-model="placement" class="w240" clearable placeholder="全部" @change="load">
          <el-option v-for="p in placements" :key="p" :label="p" :value="p" />
        </el-select>
        <el-button :icon="Refresh" size="small" :loading="loading" @click="load">刷新</el-button>
        <span class="filter-hint">
          坐标先按视口归一化到 0~1 再分桶，所以不同分辨率的点击落在同一个格子里 ——
          否则 1440 宽的屏幕会把所有点击挤在左上角。
        </span>
      </div>
    </el-card>

    <el-row :gutter="16">
      <el-col :md="24" :lg="15">
        <ChartPanel
          title="点击热力网格"
          :subtitle="gridSubtitle"
          :option="heatmapOption"
          :loading="loading"
          :error="error"
          :height="440"
        >
          <template #footer>
            <div class="footnote">
              越亮 = 点击数越多。<code>dt</code> 锚定区间内最新一天（点击分布是快照不是趋势）。
              这张图与其它页面的数据来源不同：它由 <b>Flink 边到边</b>聚合写入 MySQL 的
              <code>t_click_grid</code>，不经过 Spark 批处理。
            </div>
          </template>
        </ChartPanel>
      </el-col>
      <el-col :md="24" :lg="9">
        <el-card shadow="never" class="table-card" v-loading="loading">
          <template #header>
            <div class="panel-head">
              <span class="panel-title">点击数 Top 格子</span>
              <el-tag size="small" type="info" effect="plain">{{ rows.length }} 格</el-tag>
            </div>
          </template>
          <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
          <el-table v-else :data="topCells" size="small" stripe max-height="400">
            <el-table-column label="位置 (x, y)" min-width="110">
              <template #default="{ row }">({{ row.gridX }}, {{ row.gridY }})</template>
            </el-table-column>
            <el-table-column prop="placement" label="区域" min-width="120" show-overflow-tooltip />
            <el-table-column label="点击数" width="100" align="right">
              <template #default="{ row }">{{ plainNumber(row.clicks) }}</template>
            </el-table-column>
            <el-table-column label="去重用户" width="110" align="right">
              <template #default="{ row }">{{ plainNumber(row.users) }}</template>
            </el-table-column>
          </el-table>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import { Refresh } from '@element-plus/icons-vue'
import ChartPanel from '../../components/ChartPanel.vue'
import { getHeatmap, getPlacements } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { TOOLTIP, emptyOption } from '../../utils/charts'
import { compactNumber, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

const placement = ref('')
const placements = ref([])
const rows = ref([])
const loading = ref(false)
const error = ref('')

const snapshotDt = computed(() => (rows.value.length ? rows.value[0].dt : ''))

/** 格数取响应里的最大值而不是写死 20：改分桶粒度时前端不用跟着改。 */
const gridSize = computed(() => {
  const sizes = rows.value.map((r) => Number(r.gridSize || 0))
  const max = Math.max(0, ...sizes)
  if (max > 0) return max
  const coords = rows.value.flatMap((r) => [Number(r.gridX || 0), Number(r.gridY || 0)])
  return Math.max(0, ...coords) + 1
})

const gridSubtitle = computed(() =>
  snapshotDt.value ? `快照 ${snapshotDt.value} · ${gridSize.value}×${gridSize.value} 网格` : ''
)

const topCells = computed(() =>
  [...rows.value].sort((a, b) => Number(b.clicks || 0) - Number(a.clicks || 0)).slice(0, 50)
)

const heatmapOption = computed(() => {
  if (!rows.value.length) return emptyOption('当前区间没有点击数据')
  const n = gridSize.value || 1
  const data = rows.value.map((r) => [Number(r.gridX), Number(r.gridY), Number(r.clicks || 0)])
  const maxClicks = Math.max(1, ...data.map((d) => d[2]))
  return {
    tooltip: {
      ...TOOLTIP,
      trigger: 'item',
      formatter: (p) => {
        const [x, y, v] = p.value
        const cell = rows.value.find((r) => Number(r.gridX) === x && Number(r.gridY) === y)
        return `格子 (${x}, ${y})<br/>点击 ${compactNumber(v)}`
          + (cell?.placement ? `<br/>区域 ${cell.placement}` : '')
          + (cell?.users !== undefined ? `<br/>去重用户 ${plainNumber(cell.users)}` : '')
      }
    },
    grid: { left: 44, right: 20, top: 16, bottom: 76 },
    xAxis: {
      type: 'category',
      data: Array.from({ length: n }, (_, i) => i),
      splitArea: { show: true },
      axisLabel: { color: '#909399', fontSize: 10 },
      name: '横向格',
      nameLocation: 'middle',
      nameGap: 26,
      nameTextStyle: { color: '#909399', fontSize: 11 }
    },
    yAxis: {
      type: 'category',
      // inverse：格子 (0,0) 是页面左上角，y 轴向下增长才符合"看页面"的直觉。
      inverse: true,
      data: Array.from({ length: n }, (_, i) => i),
      splitArea: { show: true },
      axisLabel: { color: '#909399', fontSize: 10 },
      name: '纵向格',
      nameLocation: 'middle',
      nameGap: 26,
      nameTextStyle: { color: '#909399', fontSize: 11 }
    },
    visualMap: {
      min: 0,
      max: maxClicks,
      calculable: true,
      orient: 'horizontal',
      left: 'center',
      bottom: 6,
      itemWidth: 12,
      itemHeight: 90,
      textStyle: { fontSize: 11, color: '#909399' },
      inRange: {
        color: ['#EBF3FF', '#A8CCFF', '#5C9DFF', '#2F7BE8', '#1B4FA8']
      }
    },
    series: [
      {
        name: '点击数',
        type: 'heatmap',
        data,
        label: { show: false },
        itemStyle: { borderColor: '#fff', borderWidth: 1 },
        emphasis: { itemStyle: { shadowBlur: 6, shadowColor: 'rgba(0,0,0,0.3)' } }
      }
    ]
  }
})

async function load() {
  loading.value = true
  try {
    const params = { ...store.windowParams }
    if (placement.value) params.placement = placement.value
    const [heat, place] = await Promise.all([
      getHeatmap(params),
      getPlacements(store.windowParams)
    ])
    rows.value = heat.data || []
    placements.value = place.data || []
    error.value = ''
  } catch (e) {
    error.value = e?.message || '热力数据加载失败'
    rows.value = []
  } finally {
    loading.value = false
  }
}

onMounted(async () => {
  await store.loadMeta()
  load()
})

watch(() => store.windowParams, load, { deep: true })
</script>

<style scoped>
.page { display: flex; flex-direction: column; }
.filter-card { border-radius: 10px; border: 1px solid #EBEEF5; margin-bottom: 16px; }
.filter-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.filter-label { font-size: 13px; color: #606266; font-weight: 500; }
.filter-hint { font-size: 12px; color: #909399; line-height: 1.6; max-width: 620px; }
.w240 { width: 240px; }
.table-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.panel-head { display: flex; align-items: center; justify-content: space-between; }
.panel-title { font-size: 15px; font-weight: 600; color: #303133; }
.footnote { font-size: 12px; line-height: 1.8; color: #909399; }
.footnote code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}
</style>
