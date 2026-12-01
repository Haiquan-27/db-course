<template>
  <div class="page">
    <!-- 指标卡：值取"最新一天（T+1）"，环比取趋势数组里它的前一天 -->
    <el-row :gutter="16" class="card-row">
      <el-col v-for="c in cards" :key="c.label" :xs="24" :sm="12" :md="8" :lg="4">
        <StatCard v-bind="c" />
      </el-col>
    </el-row>

    <el-row :gutter="16">
      <el-col :md="24" :lg="16">
        <ChartPanel
          title="核心指标日趋势"
          :subtitle="trendSubtitle"
          :option="trendOption"
          :loading="loadingTrend"
          :error="errorTrend"
          :height="330"
        />
      </el-col>
      <el-col :md="24" :lg="8">
        <ChartPanel
          title="实时事件量"
          :subtitle="realtime?.available ? `实时层 dt=${realtime.dt}` : '实时层（Flink 直写）'"
          :option="realtimeOption"
          :loading="loadingHome"
          :error="errorHome"
          :note="realtimeNote"
          :height="330"
        />
      </el-col>
    </el-row>

    <el-row :gutter="16" class="mt16">
      <el-col :md="24" :lg="16">
        <ChartPanel
          title="分钟级在线设备数"
          subtitle="Flink 按分钟精确去重 → MySQL，页面刷新即时可见"
          :option="onlineOption"
          :loading="loadingOnline"
          :error="errorOnline"
          :height="300"
        >
          <template #footer>
            <div class="footnote">
              这是 Flink 在每个分钟窗口里对 <code>device_id</code> 精确去重后的结果
              （不是 Redis HLL 的估计值）；单位是<b>设备</b>不是人。
              它与上面那条 T+1 的曲线并排：一条是"截至昨日"，一条是"此刻"。
            </div>
          </template>
        </ChartPanel>
      </el-col>
      <el-col :md="24" :lg="8">
        <el-card shadow="never" class="path-card">
          <template #header>
            <div class="path-head">数据从哪来</div>
          </template>
          <div class="path-item">
            <el-tag size="small" type="success" effect="plain">预聚合</el-tag>
            <div>
              <div class="path-title">与本页所有图表</div>
              <div class="path-desc">
                Spark 批处理把指标提前聚合进 <code>ads_*</code> 表（MySQL），
                查询只是按主键取一段行；前面还有 Redis 缓存。
              </div>
            </div>
          </div>
          <div class="path-item">
            <el-tag size="small" type="warning" effect="plain">现算</el-tag>
            <div>
              <div class="path-title">留存分析页的"单用户点查"</div>
              <div class="path-desc">
                没有预聚合，走 Spark SQL 对 Hive 现算，耗时随扫描量增长 ——
                去留存页能看到实测耗时。
              </div>
            </div>
          </div>
          <div class="path-item">
            <el-tag size="small" type="info" effect="plain">实时</el-tag>
            <div>
              <div class="path-title">上面右侧两个面板</div>
              <div class="path-desc">
                回放器 → Flume → Kafka → Flink 边到边写 MySQL/Redis，
                不经过 Spark 批处理。
              </div>
            </div>
          </div>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import ChartPanel from '../../components/ChartPanel.vue'
import StatCard from '../../components/StatCard.vue'
import { getOnlineDevices, getOverview, getOverviewHome } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, TOOLTIP, VALUE_AXIS, barSeries, compactAxisLabel, dataRange, emptyOption, lineSeries } from '../../utils/charts'
import { compactNumber, deltaPercent, money } from '../../utils/format'

const store = useAnalyticsStore()

const trend = ref([])
const home = ref(null)
const online = ref([])

const loadingTrend = ref(false)
const loadingHome = ref(false)
const loadingOnline = ref(false)
const errorTrend = ref('')
const errorHome = ref('')
const errorOnline = ref('')

const realtime = computed(() => home.value?.realtime || null)
/** 实时层没数据不是错误，是一句提示 —— 见 ChartPanel 对 error/note 的区分。 */
const realtimeNote = computed(() => {
  const r = realtime.value
  if (!r) return ''
  return r.available ? '' : (r.note || '实时层还没有数据')
})

const latest = computed(() => trend.value.at(-1) || null)
const previous = computed(() => (trend.value.length > 1 ? trend.value.at(-2) : null))

const trendSubtitle = computed(() => {
  if (!latest.value) return 'Spark 预聚合到 MySQL（T+1）'
  return `截至 ${latest.value.dt} · Spark 预聚合到 MySQL，前端只做取行`
})

/** 环比只在"前一天确实在区间里"时才算 —— 否则拿上个月的最后一天冒充昨天。 */
function changeOf(field) {
  if (!latest.value || !previous.value) return ''
  const expectedPrev = dayBefore(latest.value.dt)
  if (expectedPrev && previous.value.dt !== expectedPrev) return ''
  return deltaPercent(latest.value[field], previous.value[field])
}

function dayBefore(dt) {
  if (!dt) return ''
  const d = new Date(dt + 'T00:00:00Z')
  if (Number.isNaN(d.getTime())) return ''
  d.setUTCDate(d.getUTCDate() - 1)
  return d.toISOString().slice(0, 10)
}

const cards = computed(() => {
  const r = latest.value
  if (!r) return []
  return [
    {
      label: '活跃用户数',
      hint: 'login 事件由 DWD 派生（每个用户每天一条），口径 = 当天有会话（session_id）的用户，也就是这里的 DAU。',
      value: r.dau,
      change: changeOf('dau'),
      color: '#409EFF',
      icon: 'User'
    },
    {
      label: '页面浏览 PV',
      value: r.pv,
      change: changeOf('pv'),
      color: '#67C23A',
      icon: 'View'
    },
    {
      label: '下单用户数',
      value: r.orderUsers,
      change: changeOf('orderUsers'),
      color: '#E6A23C',
      icon: 'ShoppingCart'
    },
    {
      label: '支付用户数',
      hint: '支付口径 = orders.pay_time 非空（不是 status="paid"）。',
      value: r.payUsers,
      change: changeOf('payUsers'),
      color: '#F56C6C',
      icon: 'Wallet'
    },
    {
      label: 'GMV',
      value: r.gmv,
      formatter: 'money',
      change: changeOf('gmv'),
      color: '#8E44AD',
      icon: 'Money',
      compareLabel: '较前一日'
    },
    {
      label: '客单价 AOV',
      value: r.aov,
      formatter: 'money',
      change: changeOf('aov'),
      color: '#00BCD4',
      icon: 'PriceTag',
      compareLabel: '较前一日'
    }
  ]
})

const trendOption = computed(() => {
  if (!trend.value.length) return emptyOption()
  const x = trend.value.map((d) => d.dt)
  // 两条线量级差 5 倍（DAU 三十几万 / PV 一百九十万），各自贴合自己的数据区间；
  // 从 0 起画会把一周的波动压成两条贴顶的直线（见 dataRange 的注释）。
  const dauRange = dataRange(trend.value.map((d) => d.dau))
  const pvRange = dataRange(trend.value.map((d) => d.pv))
  return {
    tooltip: TOOLTIP,
    legend: {
      data: ['活跃用户数', '页面浏览 PV'],
      bottom: 0,
      icon: 'circle',
      itemWidth: 8,
      itemHeight: 8,
      textStyle: { fontSize: 12, color: '#606266' }
    },
    grid: { ...GRID, top: 20, right: 62 },
    xAxis: { ...CATEGORY_AXIS, data: x },
    yAxis: [
      { ...VALUE_AXIS, name: '活跃用户', min: dauRange[0], max: dauRange[1], nameTextStyle: { color: '#909399', fontSize: 11 }, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
      { ...VALUE_AXIS, name: 'PV', min: pvRange[0], max: pvRange[1], nameTextStyle: { color: '#909399', fontSize: 11 }, splitLine: { show: false }, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } }
    ],
    series: [
      lineSeries('活跃用户数', trend.value.map((d) => d.dau), 0, { area: true }),
      lineSeries('页面浏览 PV', trend.value.map((d) => d.pv), 1, { yAxisIndex: 1 })
    ]
  }
})

const realtimeOption = computed(() => {
  const list = realtime.value?.available ? (realtime.value.byEvent || []) : []
  if (!list.length) return emptyOption('实时层还没有数据')
  const rows = [...list].sort((a, b) => Number(b.cnt) - Number(a.cnt))
  return {
    tooltip: { ...TOOLTIP, trigger: 'item', formatter: (p) => `${p.name}<br/>${compactNumber(p.value)} 条` },
    grid: { left: 8, right: 24, top: 10, bottom: 8, containLabel: true },
    xAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    yAxis: {
      type: 'category',
      inverse: true,
      data: rows.map((r) => r.eventName),
      axisLine: { lineStyle: { color: '#E4E7ED' } },
      axisTick: { show: false },
      axisLabel: { color: '#909399', fontSize: 11 }
    },
    series: [barSeries('事件量', rows.map((r) => r.cnt), 0, { horizontal: true })]
  }
})

const onlineOption = computed(() => {
  if (!online.value.length) return emptyOption('实时层还没有分钟级在线数据')
  const x = online.value.map((p) => minuteLabel(p.minuteOfDay))
  return {
    tooltip: TOOLTIP,
    grid: { ...GRID, top: 20 },
    xAxis: { ...CATEGORY_AXIS, data: x, axisLabel: { ...CATEGORY_AXIS.axisLabel, interval: Math.max(0, Math.floor(x.length / 12)) } },
    yAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    series: [lineSeries('在线设备数', online.value.map((p) => p.onlineUv), 3, { area: true })]
  }
})

function minuteLabel(m) {
  const n = Number(m)
  if (!Number.isFinite(n)) return String(m ?? '')
  const h = String(Math.floor(n / 60)).padStart(2, '0')
  const mm = String(n % 60).padStart(2, '0')
  return `${h}:${mm}`
}

async function loadTrend() {
  loadingTrend.value = true
  try {
    const res = await getOverview(store.windowParams)
    trend.value = res.data || []
    errorTrend.value = ''
  } catch (e) {
    errorTrend.value = e?.message || '总览趋势加载失败'
    trend.value = []
  } finally {
    loadingTrend.value = false
  }
}

async function loadHome() {
  loadingHome.value = true
  try {
    const res = await getOverviewHome()
    home.value = res.data || null
    errorHome.value = ''
  } catch (e) {
    errorHome.value = e?.message || '首页数据加载失败'
  } finally {
    loadingHome.value = false
  }
}

async function loadOnline() {
  loadingOnline.value = true
  try {
    const res = await getOnlineDevices()
    online.value = res.data || []
    errorOnline.value = ''
  } catch (e) {
    errorOnline.value = e?.message || '在线设备加载失败'
  } finally {
    loadingOnline.value = false
  }
}

onMounted(async () => {
  // 先等 meta 把服务端窗口拿到手，否则会用空区间请求一次（服务端会给默认值，
  // 但那就等于前端没有采纳服务端的窗口定义）。
  await store.loadMeta()
  loadTrend()
  loadHome()
  loadOnline()
})

watch(() => store.windowParams, loadTrend, { deep: true })
</script>

<style scoped>
.page { display: flex; flex-direction: column; }
.card-row { margin-bottom: 16px; }
.card-row .el-col { margin-bottom: 16px; }
.mt16 { margin-top: 16px; }

.path-card { border-radius: 10px; border: 1px solid #EBEEF5; height: 100%; }
.path-head { font-size: 15px; font-weight: 600; color: #303133; }
.path-item { display: flex; gap: 10px; padding: 10px 0; border-bottom: 1px dashed #F2F3F5; }
.path-item:last-child { border-bottom: none; }
.path-title { font-size: 13px; font-weight: 600; color: #303133; margin-bottom: 4px; }
.path-desc { font-size: 12px; line-height: 1.6; color: #909399; }
.path-desc code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}
.footnote { font-size: 12px; line-height: 1.6; color: #909399; }
</style>
