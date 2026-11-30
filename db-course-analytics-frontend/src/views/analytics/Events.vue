<template>
  <div class="page">
    <el-card shadow="never" class="filter-card">
      <div class="filter-row">
        <span class="filter-label">事件</span>
        <el-select v-model="eventName" clearable placeholder="全部事件" class="w220" @change="load">
          <el-option v-for="n in store.eventNames" :key="n" :label="n" :value="n" />
        </el-select>
        <span class="filter-hint">
          选"全部事件"时只给总量（PV / 会话数）—— <b>去重用户数不能跨事件相加</b>，
          同一个用户会同时出现在多个事件里。要看 UV 就选单个事件。
        </span>
      </div>
    </el-card>

    <el-row :gutter="16">
      <el-col :md="24" :lg="16">
        <ChartPanel
          :title="eventName ? `「${eventName}」的趋势` : '全部事件的总量趋势'"
          subtitle="ads_event_daily · 一天一行"
          :option="trendOption"
          :loading="loading"
          :error="error"
          :height="330"
        />
      </el-col>
      <el-col :md="24" :lg="8">
        <ChartPanel
          :title="eventName ? '人均事件数与会话数' : '事件量分布'"
          :subtitle="eventName ? '每活跃用户平均触发几次' : '窗口内各事件 PV 合计'"
          :option="sideOption"
          :loading="loading"
          :error="error"
          :height="330"
        />
      </el-col>
    </el-row>

    <el-card shadow="never" class="table-card" v-loading="loading">
      <template #header>
        <div class="panel-head">
          <span class="panel-title">明细</span>
          <el-tag size="small" type="info" effect="plain">{{ rows.length }} 行 · 按 dt 升序</el-tag>
        </div>
      </template>
      <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
      <el-table v-else :data="rows" size="small" max-height="380" stripe>
        <el-table-column prop="dt" label="日期" width="110" fixed />
        <el-table-column prop="eventName" label="事件" min-width="140" />
        <el-table-column label="PV" width="120" align="right">
          <template #default="{ row }">{{ plainNumber(row.pv) }}</template>
        </el-table-column>
        <el-table-column label="UV（去重用户）" width="140" align="right">
          <template #default="{ row }">{{ plainNumber(row.uv) }}</template>
        </el-table-column>
        <el-table-column label="设备数" width="120" align="right">
          <template #default="{ row }">{{ plainNumber(row.deviceUv) }}</template>
        </el-table-column>
        <el-table-column label="会话数" width="110" align="right">
          <template #default="{ row }">{{ plainNumber(row.sessions) }}</template>
        </el-table-column>
        <el-table-column label="人均事件数" width="110" align="right">
          <template #default="{ row }">{{ plainNumber(row.eventsPerUser, 2) }}</template>
        </el-table-column>
      </el-table>
    </el-card>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import ChartPanel from '../../components/ChartPanel.vue'
import { getEventDaily } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, TOOLTIP, VALUE_AXIS, barSeries, compactAxisLabel, emptyOption, lineSeries } from '../../utils/charts'
import { compactNumber, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

const eventName = ref('')
const rows = ref([])
const loading = ref(false)
const error = ref('')

const byDate = computed(() => {
  const m = new Map()
  for (const r of rows.value) {
    if (!m.has(r.dt)) m.set(r.dt, [])
    m.get(r.dt).push(r)
  }
  return [...m.entries()].sort((a, b) => String(a[0]).localeCompare(String(b[0])))
})

/** 事件合计（窗口内），按 PV 降序。 */
const byEvent = computed(() => {
  const m = new Map()
  for (const r of rows.value) {
    m.set(r.eventName, (m.get(r.eventName) || 0) + Number(r.pv || 0))
  }
  return [...m.entries()].map(([name, pv]) => ({ name, pv })).sort((a, b) => b.pv - a.pv)
})

const trendOption = computed(() => {
  if (!rows.value.length) return emptyOption()
  const dates = byDate.value.map(([dt]) => dt)

  if (eventName.value) {
    const pv = byDate.value.map(([, rs]) => Number(rs[0]?.pv || 0))
    const uv = byDate.value.map(([, rs]) => Number(rs[0]?.uv || 0))
    const devices = byDate.value.map(([, rs]) => Number(rs[0]?.deviceUv || 0))
    return {
      tooltip: TOOLTIP,
      legend: {
        data: ['PV', 'UV（去重用户）', '设备数'],
        bottom: 0,
        icon: 'circle',
        itemWidth: 8,
        itemHeight: 8,
        textStyle: { fontSize: 12, color: '#606266' }
      },
      grid: GRID,
      xAxis: { ...CATEGORY_AXIS, data: dates },
      yAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
      series: [
        lineSeries('PV', pv, 0, { area: true }),
        lineSeries('UV（去重用户）', uv, 1),
        lineSeries('设备数', devices, 2)
      ]
    }
  }

  // 全部事件：PV 和会话数可以相加，UV 不行（跨事件去重后不是"用户数"）。
  const pv = byDate.value.map(([, rs]) => rs.reduce((s, r) => s + Number(r.pv || 0), 0))
  const sessions = byDate.value.map(([, rs]) => rs.reduce((s, r) => s + Number(r.sessions || 0), 0))
  return {
    tooltip: TOOLTIP,
    legend: {
      data: ['PV 合计', '会话数合计'],
      bottom: 0,
      icon: 'circle',
      itemWidth: 8,
      itemHeight: 8,
      textStyle: { fontSize: 12, color: '#606266' }
    },
    grid: GRID,
    xAxis: { ...CATEGORY_AXIS, data: dates },
    yAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    series: [
      lineSeries('PV 合计', pv, 0, { area: true }),
      lineSeries('会话数合计', sessions, 1)
    ]
  }
})

const sideOption = computed(() => {
  if (!rows.value.length) return emptyOption()

  if (eventName.value) {
    const dates = byDate.value.map(([dt]) => dt)
    return {
      tooltip: TOOLTIP,
      legend: {
        data: ['人均事件数', '会话数'],
        bottom: 0,
        icon: 'circle',
        itemWidth: 8,
        itemHeight: 8,
        textStyle: { fontSize: 12, color: '#606266' }
      },
      grid: { ...GRID, left: 46, right: 46 },
      xAxis: { ...CATEGORY_AXIS, data: dates },
      yAxis: [
        { ...VALUE_AXIS, name: '次/人', nameTextStyle: { color: '#909399', fontSize: 11 } },
        { ...VALUE_AXIS, name: '会话', nameTextStyle: { color: '#909399', fontSize: 11 }, splitLine: { show: false }, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } }
      ],
      series: [
        barSeries('人均事件数', byDate.value.map(([, rs]) => Number(rs[0]?.eventsPerUser || 0)), 2),
        lineSeries('会话数', byDate.value.map(([, rs]) => Number(rs[0]?.sessions || 0)), 3, { yAxisIndex: 1 })
      ]
    }
  }

  const top = byEvent.value.slice(0, 10).reverse()
  return {
    tooltip: { ...TOOLTIP, trigger: 'item', formatter: (p) => `${p.name}<br/>${compactNumber(p.value)}` },
    grid: { left: 8, right: 30, top: 10, bottom: 8, containLabel: true },
    xAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    yAxis: {
      type: 'category',
      data: top.map((e) => e.name),
      axisLine: { lineStyle: { color: '#E4E7ED' } },
      axisTick: { show: false },
      axisLabel: { color: '#909399', fontSize: 11 }
    },
    series: [barSeries('PV', top.map((e) => e.pv), 1, { horizontal: true })]
  }
})

async function load() {
  loading.value = true
  try {
    const params = { ...store.windowParams }
    if (eventName.value) params.eventName = eventName.value
    const res = await getEventDaily(params)
    rows.value = res.data || []
    error.value = ''
  } catch (e) {
    error.value = e?.message || '事件数据加载失败'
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
.filter-hint { font-size: 12px; color: #909399; line-height: 1.6; }
.w220 { width: 220px; }
.mt16 { margin-top: 16px; }
.table-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.panel-head { display: flex; align-items: center; justify-content: space-between; }
.panel-title { font-size: 15px; font-weight: 600; color: #303133; }
</style>
