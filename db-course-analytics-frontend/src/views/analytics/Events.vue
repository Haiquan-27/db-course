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

    <!--
      单日 KPI：事件分析要回答的第一个问题就是"今天登录的用户、今天购买的用户有多少"。
      值取窗口内**最新一天**（T+1 的最后一天），不和趋势图一样按天铺开 ——
      去重用户数不能跨天相加（同一个人连着登录三天会被算成三个"登录用户"），
      所以这里只给一天 + 环比其前一天，和总览页同一个口径。
    -->
    <el-row v-if="cards.length" :gutter="16" class="card-row">
      <el-col v-for="c in cards" :key="c.label" :xs="12" :sm="12" :md="6">
        <StatCard v-bind="c" />
      </el-col>
    </el-row>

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
import StatCard from '../../components/StatCard.vue'
import { getEventDaily, getOverview } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, TOOLTIP, VALUE_AXIS, barSeries, compactAxisLabel, emptyOption, lineSeries } from '../../utils/charts'
import { compactNumber, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

const eventName = ref('')
const rows = ref([])
/** 窗口内最新一天的平台指标（ads_overview_daily 的一行），给顶部 KPI 卡用。 */
const latest = ref(null)
const loading = ref(false)
const error = ref('')

/**
 * 四张卡都是"单日去重用户数"。
 *
 * 为什么"登录"要专门写一句 hint：数据集原始的 event_name 里**没有 login**，它是
 * DWD 层派生出来的事件（每个"当天有会话"(user_id, dt) 一条），所以下拉框里能选到它；
 * 口径仍然是"该用户当天有会话（session_id 去重）"，也就是 DAU。
 */
const cards = computed(() => {
  const r = latest.value
  if (!r) return []
  return [
    {
      label: '登录用户数',
      hint: 'login 事件由 DWD 派生（每个用户每天一条），口径 = 当天有会话（session_id 去重）的用户，等于活跃用户数（DAU）。',
      value: r.dau,
      color: '#409EFF',
      icon: 'User'
    },
    {
      label: '注册用户数',
      hint: 'users.register_time 落在当天的用户。',
      value: r.newUsers,
      color: '#67C23A',
      icon: 'Plus'
    },
    {
      label: '下单用户数',
      hint: '当天有订单（orders.create_time 落在当天）的去重用户。',
      value: r.orderUsers,
      color: '#E6A23C',
      icon: 'ShoppingCart'
    },
    {
      label: '购买用户数',
      hint: '支付口径 = orders.pay_time 非空（不是 status="paid"）。',
      value: r.payUsers,
      color: '#F56C6C',
      icon: 'Wallet'
    }
  ]
})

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
  const params = { ...store.windowParams }
  // KPI 卡和趋势图一起拉：两次请求互不依赖，串行会把页面白屏时间翻倍。
  // KPI 失败只是少一排卡片（latest 置空即整排不渲染），不该让趋势图也报错。
  const kpiPromise = getOverview(params)
    .then((res) => { latest.value = (res.data || []).at(-1) || null })
    .catch(() => { latest.value = null })

  try {
    const p = { ...params }
    if (eventName.value) p.eventName = eventName.value
    const res = await getEventDaily(p)
    rows.value = res.data || []
    error.value = ''
  } catch (e) {
    error.value = e?.message || '事件数据加载失败'
    rows.value = []
  } finally {
    await kpiPromise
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
.card-row { margin-bottom: 16px; }
.card-row .el-col { margin-bottom: 16px; }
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
