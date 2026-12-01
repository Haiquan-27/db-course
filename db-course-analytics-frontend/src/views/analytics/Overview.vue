<template>
  <div class="page">
    <!-- 指标卡：值取"最新一天（T+1）"，环比取趋势数组里它的前一天 -->
    <el-row :gutter="16" class="card-row">
      <!--
        1440 宽的屏幕上内容区约 1200px。六张卡按 lg=4 排是一行，每张只剩 ~180px，
        而值（"36.19万"）就要 ~100px，结果每张卡都被截成 "36.1…"。
        lg 三张一行、xl 六张一行：常见笔记本/台式都读得全。
      -->
      <el-col v-for="c in cards" :key="c.label" :xs="24" :sm="12" :md="8" :lg="8" :xl="4">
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
        >
          <template #extra>
            <AxisScaleSwitch v-model="trendScale" />
          </template>
          <template #footer>
            <div class="footnote">
              纵轴默认<b>从 0 起</b>：两条线都近似平直，那正是数据的真实形状{{ flatnessText }}。
              把轴截断到数据区间（"按数据缩放"）能把这点波动放大给看清 ——
              但那样画出来的锯齿是<b>被放大的</b>，不是业务在剧烈震荡。
              两条线量级差 5 倍，所以各用一根纵轴（左：活跃用户，右：PV）。
            </div>
          </template>
        </ChartPanel>
      </el-col>
      <el-col :md="24" :lg="8">
        <ChartPanel
          title="实时事件量"
          :subtitle="realtime?.available ? `dt=${realtime.dt} · 回放累计` : '实时层（Flink 直写）'"
          :option="realtimeOption"
          :loading="loadingHome"
          :error="errorHome"
          :note="realtimeNote"
          :height="330"
        >
          <template #footer>
            <div class="footnote">
              事件名比事件分析页少，不是漏数：这里只统计<b>走 Kafka 的</b>事件 ——
              数据集原生的 10 类，加上回放器补投的 <code>order</code>（共 11 类）。
              <code>login</code> 是 DWD 批处理派生出来的，根本不进实时链路，
              所以这条图里永远不会出现它（要看 12 类事件全集去事件分析页）。
              另外实时链路是<b>逐条消费</b>的，画的是 Flink 已经处理完的那部分：
              回放器的投递速度高于作业的处理速度，积压没排完之前，排在每天回放末尾的
              <code>order</code> 会比其它事件晚很多才出现。
            </div>
          </template>
        </ChartPanel>
      </el-col>
    </el-row>

    <el-row :gutter="16" class="mt16">
      <el-col :md="24" :lg="16">
        <ChartPanel
          title="分钟级在线设备数"
          subtitle="Flink 按分钟精确去重 → MySQL，每 30 秒自动刷新"
          :option="onlineOption"
          :loading="loadingOnline"
          :error="errorOnline"
          :height="300"
        >
          <template #extra>
            <AxisScaleSwitch v-model="onlineScale" />
          </template>
          <template #footer>
            <div class="footnote">
              这是 Flink 在每个分钟窗口里对 <code>device_id</code> 精确去重后的结果
              （不是 Redis HLL 的估计值）；单位是<b>设备</b>不是人。
              它与上面那条 T+1 的曲线并排：一条是"截至昨日"，一条是"此刻"。
              横轴是事件时间的分钟刻度（UTC，与数据分区口径一致）；浏览器在 UTC+8，
              所以轴上 12:00 对应本地 20:00 —— 这条曲线只用来读形状，不当作本地钟点。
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
              <div class="path-title">T+1 图表（指标卡、日趋势）</div>
              <div class="path-desc">
                Spark 批处理把指标提前聚合进 <code>ads_*</code> 表（MySQL），
                查询只是按主键取一段行；前面还有 Redis 缓存。
              </div>
            </div>
          </div>
          <div class="path-item">
            <el-tag size="small" type="info" effect="plain">实时</el-tag>
            <div>
              <div class="path-title">右侧两个面板</div>
              <div class="path-desc">
                回放器 → Flume → Kafka → Flink 实时写入 MySQL/Redis；
                在线设备曲线每 30 秒自动刷新。
              </div>
            </div>
          </div>
          <div class="path-item">
            <el-tag size="small" type="warning" effect="plain">口径</el-tag>
            <div>
              <div class="path-title">日期与去重</div>
              <div class="path-desc">
                分区按 UTC 切、整体时效 T+1；顶栏的"数据截至"是最新有数据的那一天，
                不一定等于查询窗口的结束日。去重用户数不能跨事件/跨天相加。
              </div>
            </div>
          </div>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import ChartPanel from '../../components/ChartPanel.vue'
import StatCard from '../../components/StatCard.vue'
import AxisScaleSwitch from '../../components/AxisScaleSwitch.vue'
import { getOnlineDevices, getOverview, getOverviewHome } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, TOOLTIP, VALUE_AXIS, axisRange, barSeries, compactAxisLabel, emptyOption, lineSeries } from '../../utils/charts'
import { compactNumber, deltaPercent, moneyCompact, spreadText } from '../../utils/format'

const store = useAnalyticsStore()

/**
 * 两张日/分钟级曲线的纵轴口径。默认从 0 起（见 `axisRange`）——
 * 这两条曲线量级都是"十几万 / 几百"，波动都小于 1%，贴合数据区间画出来的锯齿
 * 会把 0.2% 的抖动说成崩盘。
 */
const trendScale = ref('zero')
const onlineScale = ref('zero')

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
/**
 * 实时层没数据不是错误，是一句提示 —— 见 ChartPanel 对 error/note 的区分。
 *
 * 有数据时也要说清口径：Flink 的计数是"每 5 分钟窗口的新增量累加"，回放器
 * 重复回放同一日时会继续累加，所以这张图的数会大于该日的真实总量。
 * 真实日总量看上面那条 T+1 趋势（或事件分析页），这里只回答"实时链路此刻收到了多少"。
 */
const realtimeNote = computed(() => {
  const r = realtime.value
  if (!r) return ''
  if (!r.available) return r.note || '实时层还没有数据'
  return '实时计数按 (dt, 事件) 累加写入（至少一次语义）：回放器重复回放同一日时会大于该日真实总量，真实日总量以 T+1 预聚合为准。'
})

const latest = computed(() => trend.value.at(-1) || null)
const previous = computed(() => (trend.value.length > 1 ? trend.value.at(-2) : null))

/**
 * 脚注里那句"波动有多大"必须从数据算，不能写死（原来写的是"都在 ±0.3% 以内"，
 * 实测极差 0.32% —— 按"±0.3%"= 半幅读还算对（半幅 0.16%），按"波动 0.3%"= 区间读
 * 就已经是假话，而这句中文两种读法都成立。数字贴着自己的声称边界，窗口一换就翻。
 * 见 utils/format.js 的 spreadText：它同时报极差和半幅，避免"±0.3%"到底指哪个的歧义。
 * 数据没到位时返回空串，脚注整段不渲染，而不是印出一对空括号。
 */
const flatnessText = computed(() => {
  const dau = spreadText(trend.value.map((d) => d.dau), 'DAU')
  const pv = spreadText(trend.value.map((d) => d.pv), 'PV')
  const parts = [dau, pv].filter(Boolean)
  return parts.length ? `（窗口内 ${parts.join('；')}）` : ''
})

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

/**
 * 环比标签要带真实日期，不能写死"较昨日"。
 *
 * 数据是 T+1 且回放/批处理可能滞后，顶栏"数据截至"经常不是昨天（今天 12-01，
 * 最新分区是 11-25）—— 此时"较昨日"会让人以为在跟 11-30 比，而实际比的是 11-24。
 * changeOf 只在 previous.dt 恰好是 latest.dt 的前一天时才给值，所以这里拿它当标签
 * 一定和数字对得上（没有变化率时整行不渲染，标签也不会露出来）。
 */
const compareLabel = computed(() =>
  previous.value?.dt ? `较 ${String(previous.value.dt).slice(5)}` : '较前一日'
)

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
      // 指标卡用压缩金额（¥1203.96万），原值在趋势/明细里仍可核对。
      formatter: moneyCompact,
      change: changeOf('gmv'),
      color: '#8E44AD',
      icon: 'Money'
    },
    {
      label: '客单价 AOV',
      value: r.aov,
      formatter: moneyCompact,
      change: changeOf('aov'),
      color: '#00BCD4',
      icon: 'PriceTag'
    }
    // 六张卡的环比都是"最新一天 vs 它的前一天"，标签共用同一个（不要有的写"较昨日"、
    // 有的写"较前一日"：同一件事两种说法，读的人会以为两个口径不一样）。
  ].map((c) => ({ compareLabel: compareLabel.value, ...c }))
})

const trendOption = computed(() => {
  if (!trend.value.length) return emptyOption()
  const x = trend.value.map((d) => d.dt)
  // 两条线量级差 5 倍（DAU 三十几万 / PV 一百九十万），所以各用一根纵轴。
  // 口径由页面上的开关决定：默认从 0 起（诚实），"按数据缩放"才贴合各自区间。
  const dauRange = axisRange(trend.value.map((d) => d.dau), trendScale.value)
  const pvRange = axisRange(trend.value.map((d) => d.pv), trendScale.value)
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
    // top 必须留够纵轴名字的位置：ECharts 默认 nameGap=15，轴名画在 grid 顶端再往上
    // 15px 处，top:20 时字的上半截会跑到画布外（实测只画出下半截）。
    // GRID 默认的 28 是给不带 name 的轴用的 —— 这里两根轴都有名字，再放宽一点。
    grid: { ...GRID, top: 34, right: 62 },
    xAxis: { ...CATEGORY_AXIS, data: x },
    yAxis: [
      { ...VALUE_AXIS, name: '活跃用户', min: dauRange.min, max: dauRange.max, nameTextStyle: { color: '#909399', fontSize: 11 }, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
      { ...VALUE_AXIS, name: 'PV', min: pvRange.min, max: pvRange.max, nameTextStyle: { color: '#909399', fontSize: 11 }, splitLine: { show: false }, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } }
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
  // 在线设备数在几百的量级。这条曲线是"一天里的形状"（夜里低、白天高），
  // 从 0 起才读得出那个形状；贴合数据区间会把 5% 的起伏画成悬崖。
  const range = axisRange(online.value.map((p) => p.onlineUv), onlineScale.value)
  return {
    tooltip: TOOLTIP,
    grid: { ...GRID, top: 20 },
    xAxis: { ...CATEGORY_AXIS, data: x, axisLabel: { ...CATEGORY_AXIS.axisLabel, interval: Math.max(0, Math.floor(x.length / 12)) } },
    yAxis: { ...VALUE_AXIS, min: range.min, max: range.max, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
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

/**
 * silent=true 用于轮询，做两件事：
 *   1. 不盖加载遮罩 —— 每 30 秒在图表上闪一层 loading，数据本来是"悄悄换掉"的；
 *   2. 失败不弹全局 toast（`{ silent: true }` 透传查 axios，见 request.js isSilent）——
 *      否则接口一挂，toast 每 30 秒叠一条，而面板里的行内错误框已经在说同一件事。
 * 首次加载（非轮询）仍然走完整反馈：加载态 + toast，手动等的这一次要有交代。
 */
async function loadHome(silent = false) {
  if (!silent) loadingHome.value = true
  try {
    const res = await getOverviewHome({ silent })
    home.value = res.data || null
    errorHome.value = ''
  } catch (e) {
    errorHome.value = e?.message || '首页数据加载失败'
  } finally {
    if (!silent) loadingHome.value = false
  }
}

async function loadOnline(silent = false) {
  if (!silent) loadingOnline.value = true
  try {
    const res = await getOnlineDevices({ silent })
    online.value = res.data || []
    errorOnline.value = ''
  } catch (e) {
    errorOnline.value = e?.message || '在线设备加载失败'
  } finally {
    if (!silent) loadingOnline.value = false
  }
}

/**
 * 实时层每 30 秒自己刷新一次 —— "此刻"的数字不该等用户手动刷新页面。
 * 页面切到后台时跳过（document.hidden），省一次请求，也避免回来时看到一串
 * 排队中的请求。T+1 的 trend 不轮询：它的数据一天只变一次。
 */
let pollTimer = null
const POLL_MS = 30000

function startPolling() {
  if (pollTimer) return
  pollTimer = setInterval(() => {
    if (document.hidden) return
    loadHome(true)
    loadOnline(true)
  }, POLL_MS)
}

onMounted(async () => {
  // 先等 meta 把服务端窗口拿到手，否则会用空区间请求一次（服务端会给默认值，
  // 但那就等于前端没有采纳服务端的窗口定义）。
  await store.loadMeta()
  loadTrend()
  loadHome()
  loadOnline()
  startPolling()
})

onUnmounted(() => {
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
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
