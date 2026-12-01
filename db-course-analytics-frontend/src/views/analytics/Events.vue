<template>
  <div class="page">
    <el-card shadow="never" class="filter-card">
      <div class="filter-row">
        <span class="filter-label">事件</span>
        <el-select v-model="eventName" clearable placeholder="全部事件" class="w220" @change="load">
          <el-option v-for="n in store.eventNames" :key="n" :label="n" :value="n" />
        </el-select>
        <span class="filter-hint">
          选"全部事件"时只有 <b>PV</b> 可以跨事件相加 —— <b>去重用户数和会话数都不能</b>：
          同一个用户 / 同一次会话会同时出现在多个事件里。总趋势里的会话数取
          <code>ads_overview_daily</code> 的平台级去重值。要看单个事件的 UV 就选那个事件。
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
        >
          <template #extra>
            <AxisScaleSwitch v-model="trendScale" />
          </template>
          <template #footer>
            <div class="footnote">
              纵轴默认<b>从 0 起</b>。{{ volatilityText }}"按数据缩放"
              能把它放大看清 —— 代价是把这点波动画成看起来很大的锯齿。
              选单个事件时三条线（PV / UV / 设备数）共用一根轴：量级差一个数量级，
              从 0 起才能看出谁比谁大多少。
            </div>
          </template>
        </ChartPanel>
      </el-col>
      <el-col :md="24" :lg="8">
        <ChartPanel
          :title="eventName ? '人均事件数与会话数' : '事件量分布'"
          :subtitle="eventName ? '每活跃用户平均触发几次' : '点柱子可下钻到单个事件'"
          :option="sideOption"
          :loading="loading"
          :error="error"
          :height="330"
          @chart-click="onSideChartClick"
          @chart-hover="onSideChartHover"
        />
      </el-col>
    </el-row>

    <el-card shadow="never" class="table-card" v-loading="loading">
      <template #header>
        <div class="panel-head">
          <span class="panel-title">明细</span>
          <div class="head-tools">
            <el-input
              v-model="detailKeyword"
              size="small"
              clearable
              placeholder="按事件名筛选"
              class="w200"
            />
            <el-tag size="small" type="info" effect="plain">
              {{ detailRows.length }} / {{ rows.length }} 行 · 点行聚焦，点右侧柱子下钻
            </el-tag>
          </div>
        </div>
      </template>
      <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
      <template v-else>
        <div v-if="focusRow" class="focus-strip">
          <span class="focus-title">{{ focusRow.dt }} · {{ focusRow.eventName }}</span>
          <span class="focus-metric">PV <b>{{ plainNumber(focusRow.pv) }}</b></span>
          <span class="focus-metric">UV <b>{{ plainNumber(focusRow.uv) }}</b></span>
          <span class="focus-metric">设备 <b>{{ plainNumber(focusRow.deviceUv) }}</b></span>
          <span class="focus-metric">会话 <b>{{ plainNumber(focusRow.sessions) }}</b></span>
          <span class="focus-metric">人均 <b>{{ plainNumber(focusRow.eventsPerUser, 2) }}</b></span>
          <el-button
            v-if="!eventName && focusRow.eventName"
            size="small"
            type="primary"
            link
            @click="drillToEvent(focusRow.eventName)"
          >
            只看「{{ focusRow.eventName }}」→
          </el-button>
        </div>
        <el-table
          ref="detailTable"
          :data="detailRows"
          size="small"
          max-height="380"
          stripe
          :row-class-name="detailRowClass"
          @row-click="onDetailRowClick"
          @cell-mouse-enter="(row) => (hoverEvent = row.eventName)"
          @cell-mouse-leave="clearHoverEvent"
        >
          <el-table-column prop="dt" label="日期" width="110" sortable />
          <el-table-column prop="eventName" label="事件" min-width="140" sortable />
          <el-table-column prop="pv" label="PV" width="120" align="right" sortable>
            <template #default="{ row }">{{ plainNumber(row.pv) }}</template>
          </el-table-column>
          <el-table-column prop="uv" label="UV（去重用户）" width="140" align="right" sortable>
            <template #default="{ row }">{{ plainNumber(row.uv) }}</template>
          </el-table-column>
          <el-table-column prop="deviceUv" label="设备数" width="120" align="right" sortable>
            <template #default="{ row }">{{ plainNumber(row.deviceUv) }}</template>
          </el-table-column>
          <el-table-column prop="sessions" label="会话数" width="110" align="right" sortable>
            <template #default="{ row }">{{ plainNumber(row.sessions) }}</template>
          </el-table-column>
          <el-table-column prop="eventsPerUser" label="人均事件数" width="110" align="right" sortable>
            <template #default="{ row }">{{ plainNumber(row.eventsPerUser, 2) }}</template>
          </el-table-column>
        </el-table>
      </template>
    </el-card>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import ChartPanel from '../../components/ChartPanel.vue'
import StatCard from '../../components/StatCard.vue'
import AxisScaleSwitch from '../../components/AxisScaleSwitch.vue'
import { getEventDaily, getFunnel, getOverview } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, TOOLTIP, VALUE_AXIS, axisRange, barSeries, compactAxisLabel, emptyOption, lineSeries } from '../../utils/charts'
import { compactNumber, plainNumber, spreadText } from '../../utils/format'

const store = useAnalyticsStore()

/** 趋势图纵轴口径，默认从 0 起（见 `axisRange`）。 */
const trendScale = ref('zero')

const eventName = ref('')
const rows = ref([])
/** 窗口内每天的平台指标（ads_overview_daily），KPI 卡取最后一行，会话数趋势取整列。 */
const overviewRows = ref([])
const latest = computed(() => overviewRows.value.at(-1) || null)
/**
 * 截至最新一天的**累计**注册用户数（ads_funnel_daily 第 1 步）。
 * 为什么不显示"当日新增注册"：数据集的注册集中在 2026-09 之前，9 月之后
 * new_users 恒为 0 —— 一张写着 0 的卡会让整个页面看起来像没数据。
 */
const cumulativeRegistered = ref(null)
const loading = ref(false)
const error = ref('')

/** 明细区的交互状态：关键字筛选、当前聚焦行、图表 hover 联动的事件名。 */
const detailKeyword = ref('')
const focusKey = ref('')
const focusRow = ref(null)
const hoverEvent = ref('')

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
    // 漏斗接口失败时不渲染这张卡，而不是拿 newUsers 顶替 —— 0 和"没拿到"是两回事。
    cumulativeRegistered.value === null ? null : {
      label: '累计注册用户',
      hint: '注册时间不晚于该日的去重用户（ads_funnel_daily 第 1 步）。数据集在 2026-09 之后没有新注册，所以"当日新增"会是 0，这里用累计口径。',
      value: cumulativeRegistered.value,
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
  ].filter(Boolean)
})

const byDate = computed(() => {
  const m = new Map()
  for (const r of rows.value) {
    if (!m.has(r.dt)) m.set(r.dt, [])
    m.get(r.dt).push(r)
  }
  return [...m.entries()].sort((a, b) => String(a[0]).localeCompare(String(b[0])))
})

/**
 * 趋势图当前画的那条"事件量"曲线（PV）：单事件模式取该事件的 pv，
 * 全部事件模式取当日各事件 pv 之和。脚注里报的波动幅度从这一份算，与图上那条线同源。
 */
const trendPv = computed(() =>
  byDate.value.map(([, rs]) =>
    eventName.value
      ? Number(rs[0]?.pv || 0)
      : rs.reduce((s, r) => s + Number(r.pv || 0), 0)
  )
)

/**
 * 脚注里"日间波动有多大"从数据算，不写死。
 * 原来写的是"通常不到 1%" —— 那是句凭印象的话：它没说清是极差还是 ±，
 * 换到单事件下钻（某个事件一天的量可能只有几百）就未必成立，而读者没法核。
 * spreadText 把极差和半幅都报出来（见 utils/format.js）。
 */
const volatilityText = computed(() => {
  const t = spreadText(trendPv.value, '窗口内事件量的')
  return t ? `${t} —— ` : ''
})

/** 事件合计（窗口内），按 PV 降序。 */
const byEvent = computed(() => {
  const m = new Map()
  for (const r of rows.value) {
    m.set(r.eventName, (m.get(r.eventName) || 0) + Number(r.pv || 0))
  }
  return [...m.entries()].map(([name, pv]) => ({ name, pv })).sort((a, b) => b.pv - a.pv)
})

/** 明细表的筛选结果：关键字只作用于事件名，日期列仍交给表头排序。 */
const detailRows = computed(() => {
  const k = detailKeyword.value.trim().toLowerCase()
  if (!k) return rows.value
  return rows.value.filter((r) => String(r.eventName || '').toLowerCase().includes(k))
})

function rowKeyOf(row) {
  return `${row.dt}|${row.eventName}`
}

function onDetailRowClick(row) {
  focusKey.value = rowKeyOf(row)
  focusRow.value = row
}

/** 图表 hover → 明细表里同一事件的所有行着色（不改数据，只做视觉联动）。 */
function onSideChartHover(p) {
  if (eventName.value || !p) {
    hoverEvent.value = ''
    return
  }
  const top = byEvent.value.slice(0, 10).reverse()
  hoverEvent.value = top[p.dataIndex]?.name || ''
}

function clearHoverEvent() {
  hoverEvent.value = ''
}

/** 点右侧"事件量分布"的柱子 = 下钻到那个事件（和顶部下拉是同一个筛选）。 */
function onSideChartClick(p) {
  if (eventName.value || !p) return
  const top = byEvent.value.slice(0, 10).reverse()
  const item = top[p.dataIndex]
  if (item) drillToEvent(item.name)
}

function drillToEvent(name) {
  eventName.value = name
  hoverEvent.value = ''
  load()
}

function detailRowClass({ row }) {
  if (rowKeyOf(row) === focusKey.value) return 'is-focused'
  if (hoverEvent.value && row.eventName === hoverEvent.value) return 'is-linked'
  return ''
}

const trendOption = computed(() => {
  if (!rows.value.length) return emptyOption()
  const dates = byDate.value.map(([dt]) => dt)

  if (eventName.value) {
    const pv = byDate.value.map(([, rs]) => Number(rs[0]?.pv || 0))
    const uv = byDate.value.map(([, rs]) => Number(rs[0]?.uv || 0))
    const devices = byDate.value.map(([, rs]) => Number(rs[0]?.deviceUv || 0))
    // 三条线共用一根轴，量级差一个数量级；口径由开关决定（默认从 0 起，
    // 这样"UV 比设备数少多少"是能看出来的）。
    const range = axisRange([...pv, ...uv, ...devices], trendScale.value)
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
      yAxis: { ...VALUE_AXIS, min: range.min, max: range.max, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
      series: [
        lineSeries('PV', pv, 0, { area: true }),
        lineSeries('UV（去重用户）', uv, 1),
        lineSeries('设备数', devices, 2)
      ]
    }
  }

  // 全部事件：PV 可以相加（每个事件都是一次发生）；UV / 会话不行 —— 同一次会话会触发
  // 多个事件，逐事件去重后相加得到的是 (事件, 会话) 对数，比真实会话数大。
  // 会话数改用 ads_overview_daily 里平台级去重的值；某天没取到就给 null，让曲线留缺口，
  // 而不是跌到 0 假装"那天没人来"。
  const pv = byDate.value.map(([, rs]) => rs.reduce((s, r) => s + Number(r.pv || 0), 0))
  const sessionByDt = new Map(overviewRows.value.map((r) => [String(r.dt), Number(r.sessions || 0)]))
  const sessions = byDate.value.map(([dt]) => (sessionByDt.has(String(dt)) ? sessionByDt.get(String(dt)) : null))
  const range = axisRange([...pv, ...sessions], trendScale.value)
  return {
    tooltip: TOOLTIP,
    legend: {
      data: ['PV 合计', '会话数（平台去重）'],
      bottom: 0,
      icon: 'circle',
      itemWidth: 8,
      itemHeight: 8,
      textStyle: { fontSize: 12, color: '#606266' }
    },
    grid: GRID,
    xAxis: { ...CATEGORY_AXIS, data: dates },
    yAxis: { ...VALUE_AXIS, min: range.min, max: range.max, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    series: [
      lineSeries('PV 合计', pv, 0, { area: true }),
      lineSeries('会话数（平台去重）', sessions, 1)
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
    .then((res) => { overviewRows.value = res.data || [] })
    .catch(() => { overviewRows.value = [] })

  // 累计注册用户 = 漏斗第 1 步。窗口口径取库里最小的那个（通常是 1 天），
  // 因为第 1 步本身就是"register_dt <= dt"的累计值，和归因窗口无关。
  const funnelPromise = getFunnel({ ...params, window: funnelWindowDays() })
    .then((res) => {
      const step1 = (res.data || []).filter((s) => Number(s.stepNo) === 1 && s.users !== null && s.users !== undefined)
      if (!step1.length) {
        cumulativeRegistered.value = null
        return
      }
      const latestDt = step1.reduce((m, s) => (String(s.dt) > String(m.dt) ? s : m)).dt
      const row = step1.find((s) => String(s.dt) === String(latestDt))
      cumulativeRegistered.value = row ? Number(row.users) : null
    })
    .catch(() => { cumulativeRegistered.value = null })

  try {
    const p = { ...params }
    if (eventName.value) p.eventName = eventName.value
    const res = await getEventDaily(p)
    rows.value = res.data || []
    // 换了窗口/事件之后旧的光标行已经不在数据里了，清掉而不是让它指向一个幽灵。
    focusKey.value = ''
    focusRow.value = null
    hoverEvent.value = ''
    error.value = ''
  } catch (e) {
    error.value = e?.message || '事件数据加载失败'
    rows.value = []
  } finally {
    await Promise.all([kpiPromise, funnelPromise])
    loading.value = false
  }
}

/** 库里最小的漏斗窗口（通常是 1），只用来取第 1 步的累计注册数。 */
function funnelWindowDays() {
  const list = (store.funnelWindows || []).map(Number).filter((n) => n >= 1)
  return list.length ? Math.max(1, Math.min(...list)) : 1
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
.w200 { width: 200px; }
.mt16 { margin-top: 16px; }
.head-tools { display: flex; align-items: center; gap: 10px; }
.table-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.panel-head { display: flex; align-items: center; justify-content: space-between; }
.panel-title { font-size: 15px; font-weight: 600; color: #303133; }
.focus-strip {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 16px;
  padding: 8px 12px;
  margin-bottom: 10px;
  background: #F0F7FF;
  border-radius: 6px;
  font-size: 12px;
  color: #606266;
}
.focus-title { font-weight: 600; color: #303133; }
.focus-metric b { color: #409EFF; }
:deep(.el-table .is-focused) td { background: #ECF5FF !important; }
:deep(.el-table .is-linked) td { background: #F5F7FA !important; }
</style>
