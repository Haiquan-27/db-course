<template>
  <div class="page">
    <!--
      队列联动条：点右侧"队列规模"的柱子（或左侧曲线的线）选中一个队列。
      25 个队列的柱子只有长短之分，光看柱子读不出"这个队列 d7 是多少"；
      这里把它的采样日留存率排开，左图同时只强调这一条线。
    -->
    <div v-if="focusCohort" class="focus-strip">
      <span class="focus-title">队列 {{ focusCohort.date }}</span>
      <span class="focus-metric">规模 <b>{{ plainNumber(focusCohort.size) }}</b></span>
      <span v-for="p in focusCohort.points" :key="p.dayN" class="focus-metric">
        d{{ p.dayN }} <b>{{ percent(p.retentionRate) }}</b>
      </span>
      <el-tag v-if="!focusInTop" size="small" type="info" effect="plain">
        不在规模前 6，已临时加入曲线
      </el-tag>
      <el-button size="small" type="primary" link @click="clearCohort">清除</el-button>
    </div>

    <!-- ============ 留存矩阵 ============ -->
    <el-row :gutter="16">
      <el-col :md="24" :lg="14">
        <ChartPanel
          title="队列留存曲线"
          subtitle="day0 = 该队列用户的首次活跃日；留存率 = 第 N 日仍活跃 / 队列规模"
          :option="curveOption"
          :loading="loadingCohort"
          :error="errorCohort"
          :height="350"
          @chart-click="onCurveClick"
          @chart-hover="onCurveHover"
        >
          <template #extra>
            <el-select v-model="maxDayN" size="small" class="w130" @change="loadCohort">
              <el-option v-for="d in dayOptions" :key="d" :label="`看前 ${d} 日`" :value="d" />
            </el-select>
          </template>
          <template #footer>
            <div class="footnote">
              队列日 0 取的是 <code>first_active_date</code>（首次活跃），不是注册日 ——
              用注册日当起点会把"注册了但当天没来"的用户也算进队列规模，
              第 0 日留存率就永远不会是 100%。
            </div>
          </template>
        </ChartPanel>
      </el-col>
      <el-col :md="24" :lg="10">
        <ChartPanel
          title="队列规模"
          subtitle="每个队列日有多少用户（分母）· 点柱子选中队列"
          :option="sizeOption"
          :loading="loadingCohort"
          :error="errorCohort"
          :height="350"
          @chart-click="onSizeClick"
          @chart-hover="onSizeHover"
        />
      </el-col>
    </el-row>

    <!-- ============ 单用户点查（Spark 现算） ============ -->
    <el-card shadow="never" class="slow-card mt16" v-loading="store.metaLoading">
      <template #header>
        <div class="panel-head">
          <div class="head-left">
            <span class="panel-title">单用户点查</span>
            <el-tag size="small" type="warning" effect="dark" class="path-tag">Spark SQL · 无预聚合</el-tag>
          </div>
          <el-tag v-if="pointElapsed !== null" size="small" :type="pointElapsed > 1000 ? 'warning' : 'success'" effect="plain">
            实测 {{ duration(pointElapsed) }}
          </el-tag>
        </div>
      </template>

      <!--
        用 sparkAvailable（真探 TCP）而不是 sparkConfigured（URL 非空）：
        默认配置里 URL 是填着的，但 sparkThrift 在 profile 里是关闭的 ——
        按"已配置"渲染面板，用户点下去只会等 60 秒超时。
      -->
      <el-alert
        v-if="store.meta && !store.sparkAvailable"
        type="warning"
        :closable="false"
        show-icon
        title="Spark Thrift Server 当前不可达，单用户点查不可用"
        description="上面两张队列留存图读 MySQL 预聚合表，不受影响；下方只读 SQL 控制台同样走 STS，当前也不显示。"
      />

      <template v-else-if="store.meta">
        <div class="filter-row">
          <el-input v-model="userId" placeholder="用户 ID，例如 U0000001" class="w220" clearable @keyup.enter="loadUser" />
          <span class="filter-label">近</span>
          <el-input-number v-model="days" :min="1" :max="365" size="small" controls-position="right" class="w110" />
          <span class="filter-label">天，最近</span>
          <el-input-number v-model="recentOrders" :min="1" :max="100" size="small" controls-position="right" class="w110" />
          <span class="filter-label">笔订单</span>
          <el-button type="primary" size="small" :loading="loadingUser" @click="loadUser">查询</el-button>
        </div>

        <el-alert
          v-if="errorUser"
          type="error"
          :closable="false"
          show-icon
          :title="errorUser"
          class="mt12"
        />

        <template v-if="userData">
          <div class="slow-note">
            这条查询由 Spark 对 Hive 里的 <code>dws</code>/<code>dwd</code> 现算
            （4 条 SQL：画像、留存、逐日明细、最近订单），耗时
            <b>{{ duration(userData.elapsedMs) }}</b>。
            这条查询没有预聚合，耗时随扫描量增长。
          </div>

          <el-row :gutter="16" class="mt12">
            <el-col :md="24" :lg="12">
              <div class="sub-title">用户画像（dws_user_profile）</div>
              <el-descriptions v-if="profileRow" :column="2" border size="small" class="kv">
                <el-descriptions-item v-for="(v, k) in profileRow" :key="k" :label="String(k)">
                  {{ v === null || v === '' ? '-' : v }}
                </el-descriptions-item>
              </el-descriptions>
              <el-empty v-else description="没有这个用户的画像记录（ID 是否正确？）" :image-size="60" />
            </el-col>
            <el-col :md="24" :lg="12">
              <div class="sub-title">留存标记（dws_user_retention）</div>
              <el-descriptions v-if="retentionRow" :column="2" border size="small" class="kv">
                <el-descriptions-item v-for="(v, k) in retentionRow" :key="k" :label="String(k)">
                  {{ v === null || v === '' ? '-' : v }}
                </el-descriptions-item>
              </el-descriptions>
              <el-empty v-else description="没有留存记录" :image-size="60" />
            </el-col>
          </el-row>

          <el-tabs class="mt12">
            <el-tab-pane :label="`逐日明细 (${userData.daily?.length || 0})`">
              <el-table :data="userData.daily || []" size="small" stripe max-height="300">
                <el-table-column
                  v-for="c in columnsOf(userData.daily)"
                  :key="c"
                  :prop="c"
                  :label="c"
                  min-width="110"
                  show-overflow-tooltip
                  sortable
                />
              </el-table>
            </el-tab-pane>
            <el-tab-pane :label="`最近支付订单 (${userData.recentOrders?.length || 0})`">
              <el-table :data="userData.recentOrders || []" size="small" stripe max-height="300">
                <el-table-column
                  v-for="c in columnsOf(userData.recentOrders)"
                  :key="c"
                  :prop="c"
                  :label="c"
                  min-width="120"
                  show-overflow-tooltip
                  sortable
                />
              </el-table>
            </el-tab-pane>
          </el-tabs>
        </template>
      </template>
    </el-card>

    <!-- ============ 只读 SQL 控制台 ============ -->
    <!-- 走的是 STS；不可达时整张卡片不渲染，而不是给一个按了必超时的按钮。 -->
    <el-card v-if="store.sparkAvailable" shadow="never" class="sql-card mt16">
      <template #header>
        <div class="panel-head">
          <div class="head-left">
            <span class="panel-title">只读 SQL 控制台</span>
            <el-tag size="small" type="info" effect="plain">dws / dwd / ads</el-tag>
          </div>
          <el-tag v-if="sqlResult" size="small" type="success" effect="plain">
            {{ duration(sqlResult.elapsedMs) }} · {{ sqlResult.rows?.length || 0 }} 行<template v-if="sqlResult.truncated">（已截断）</template>
          </el-tag>
        </div>
      </template>

      <div class="sql-hint">
        走的还是 Spark Thrift Server。护栏是服务端强制的：只允许 <b>SELECT</b>，
        库名必须写成 <code>库.表</code> 且限定在 <code>dws</code>/<code>dwd</code>/<code>ads</code>，
        没写 <code>LIMIT</code> 会被补上，写操作/多语句/注释一律拒绝。
        这些不是前端校验 —— 前端校验挡不住 curl。
      </div>

      <el-input
        v-model="sql"
        type="textarea"
        :rows="4"
        spellcheck="false"
        class="sql-input"
        placeholder="SELECT user_id, order_cnt, total_amount FROM dws.dws_user_profile ORDER BY total_amount DESC LIMIT 10"
      />
      <div class="sql-actions">
        <el-button type="primary" size="small" :loading="loadingSql" @click="execSql">执行</el-button>
        <el-button size="small" @click="fillSample('top')">示例：消费 Top10</el-button>
        <el-button size="small" @click="fillSample('daily')">示例：某用户逐日</el-button>
      </div>

      <el-alert v-if="errorSql" type="error" :closable="false" show-icon :title="errorSql" class="mt12" />

      <template v-if="sqlResult">
        <el-table :data="sqlResult.rows || []" size="small" stripe max-height="320" class="mt12">
          <el-table-column
            v-for="c in sqlResult.columns || []"
            :key="c"
            :prop="c"
            :label="c"
            min-width="120"
            show-overflow-tooltip
            sortable
          />
        </el-table>
        <div class="sql-meta">
          来源 {{ sqlResult.source }} · 服务端执行 {{ duration(sqlResult.elapsedMs) }}
          <span v-if="sqlResult.sql" class="sql-echo">· 实际执行：{{ sqlResult.sql }}</span>
        </div>
      </template>
    </el-card>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import ChartPanel from '../../components/ChartPanel.vue'
import { getRetentionCohort, getRetentionDays, getUserOverview, runSql } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, PALETTE, TOOLTIP, VALUE_AXIS, barSeries, compactAxisLabel, emptyOption, lineSeries } from '../../utils/charts'
import { duration, percent, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

// ---- 留存矩阵 ----
const cohorts = ref([])
/**
 * 默认看前 15 日，但这只是个**初始**值：真正的可选天数由服务端给
 * （接口返回 retentionDays，实测是 0/1/3/7/14/30，去掉 0 得 1/3/7/14/30）。
 * 15 不在那串里 —— 不校正的话选择器会显示一个它自己都提供不了的项：
 * 用户改过一次之后就再也回不到 15，而页面上"当前看前 15 日"的读数是解释不通的。
 * 校正放在 onMounted 拿到服务端列表之后，见 pickDayN。
 */
const maxDayN = ref(15)
const dayOptions = ref([7, 15, 30, 60, 90])

/** 在服务端列表里挑一个尽量接近原默认值的项：不超过原值的最大项（15 → 14）。 */
function pickDayN(list) {
  if (!list.length) return maxDayN.value
  if (list.includes(maxDayN.value)) return maxDayN.value
  const below = list.filter((d) => d <= maxDayN.value)
  return below.length ? below[below.length - 1] : list[0]
}
const loadingCohort = ref(false)
const errorCohort = ref('')

// ---- 单用户点查 ----
const userId = ref('')
const days = ref(90)
const recentOrders = ref(20)
const userData = ref(null)
const loadingUser = ref(false)
const errorUser = ref('')

// ---- SQL 控制台 ----
const sql = ref('SELECT user_id, order_cnt, total_amount, rfm_segment\nFROM dws.dws_user_profile\nORDER BY total_amount DESC\nLIMIT 20')
const sqlResult = ref(null)
const loadingSql = ref(false)
const errorSql = ref('')

const pointElapsed = computed(() => (userData.value ? Number(userData.value.elapsedMs) : null))

const byCohort = computed(() => {
  const m = new Map()
  for (const r of cohorts.value) {
    if (!m.has(r.cohortDate)) m.set(r.cohortDate, [])
    m.get(r.cohortDate).push(r)
  }
  return [...m.entries()]
    .sort((a, b) => String(b[0]).localeCompare(String(a[0])))
    .map(([date, rs]) => ({
      date,
      size: Number(rs[0]?.cohortSize || 0),
      points: [...rs].sort((a, b) => Number(a.dayN) - Number(b.dayN))
    }))
})

/** 曲线最多画 6 条队列：再多颜色分不出来，图例也会盖住图。按队列规模取前 6。 */
const topCohorts = computed(() =>
  [...byCohort.value].sort((a, b) => b.size - a.size).slice(0, 6)
)

/**
 * 选中的队列（cohortDate）。两张图靠它联动：规模图上高亮那根柱子，
 * 曲线上加粗那一条、其余淡出。
 */
const activeCohort = ref('')
const hoverCohort = ref('')

const focusCohort = computed(() => byCohort.value.find((c) => c.date === activeCohort.value) || null)
const focusInTop = computed(() => topCohorts.value.some((c) => c.date === activeCohort.value))

/**
 * 实际画进曲线的队列 = 规模前 6 ∪ 选中的那个。
 * 选中的队列可能不在前 6（25 个队列里挑了一个小的），把它排除在外的话
 * "点了柱子左图却没反应"，联动就是断的。
 *
 * colorIndex 按"在规模前 6 里的位次"固定，不按数组下标：否则选中一个队列
 * 会让它后面的线整体挪一位、换色，看着像数据变了。
 */
const curveCohorts = computed(() => {
  const top = topCohorts.value
  const list = [...top]
  const sel = focusCohort.value
  if (sel && !list.some((c) => c.date === sel.date)) list.push(sel)
  return list
    .map((c) => {
      const idx = top.findIndex((t) => t.date === c.date)
      return { ...c, colorIndex: idx >= 0 ? idx : PALETTE.length - 1 }
    })
    .sort((a, b) => String(a.date).localeCompare(String(b.date)))
})

function isActiveCohort(date) {
  return activeCohort.value === date
}

function isLinkedCohort(date) {
  if (activeCohort.value) return activeCohort.value === date
  return hoverCohort.value === date
}

function selectCohort(date) {
  activeCohort.value = activeCohort.value === date ? '' : date
}

function clearCohort() {
  activeCohort.value = ''
  hoverCohort.value = ''
}

function onCurveClick(p) {
  const name = p?.seriesName
  if (name) selectCohort(String(name))
}

function onCurveHover(p) {
  hoverCohort.value = p?.seriesName ? String(p.seriesName) : ''
}

function onSizeClick(p) {
  const date = p?.name
  if (date) selectCohort(String(date))
}

function onSizeHover(p) {
  hoverCohort.value = p?.name ? String(p.name) : ''
}

const curveOption = computed(() => {
  if (!curveCohorts.value.length) return emptyOption()
  const maxDay = Math.max(...curveCohorts.value.map((c) => c.points.at(-1)?.dayN || 0))
  const dimmed = !!(activeCohort.value || hoverCohort.value)
  return {
    tooltip: { ...TOOLTIP, valueFormatter: (v) => percent(v) },
    legend: {
      bottom: 0,
      icon: 'circle',
      itemWidth: 8,
      itemHeight: 8,
      textStyle: { fontSize: 11, color: '#606266' },
      type: 'scroll'
    },
    grid: { ...GRID, bottom: 52 },
    xAxis: {
      ...CATEGORY_AXIS,
      data: Array.from({ length: maxDay + 1 }, (_, i) => `d${i}`),
      axisLabel: { ...CATEGORY_AXIS.axisLabel, interval: maxDay > 15 ? 2 : 0 }
    },
    yAxis: {
      ...VALUE_AXIS,
      min: 0,
      max: 1,
      axisLabel: { ...VALUE_AXIS.axisLabel, formatter: (v) => (Number(v) * 100).toFixed(0) + '%' }
    },
    series: curveCohorts.value.map((c) => {
      const arr = new Array(maxDay + 1).fill(null)
      for (const p of c.points) arr[Number(p.dayN)] = Number(p.retentionRate)
      // 采样日之间是 null（没采那个点），不是"留存为 0"；不 connectNulls 的话
      // 曲线只剩 d0→d1 一小段，后面 d3/d7/d14 全部断开看不见。
      const s = lineSeries(String(c.date), arr, c.colorIndex, { smooth: false, connectNulls: true })
      // 6 条线叠在一起时分不出哪条是哪条：选中的加粗 + 画点，其余淡出。
      const linked = isLinkedCohort(c.date)
      const faded = dimmed && !linked
      s.lineStyle = { ...s.lineStyle, width: isActiveCohort(c.date) ? 3.5 : 2, opacity: faded ? 0.18 : 1 }
      s.itemStyle = { ...s.itemStyle, opacity: faded ? 0.18 : 1 }
      s.symbol = isActiveCohort(c.date) ? 'circle' : 'none'
      s.symbolSize = 7
      return s
    })
  }
})

const sizeOption = computed(() => {
  if (!byCohort.value.length) return emptyOption()
  const list = [...byCohort.value].sort((a, b) => String(a.date).localeCompare(String(b.date)))
  const dimmed = !!(activeCohort.value || hoverCohort.value)
  const bar = barSeries('队列规模', [], 4, { horizontal: true })
  return {
    tooltip: { ...TOOLTIP, trigger: 'item' },
    grid: { left: 8, right: 50, top: 10, bottom: 8, containLabel: true },
    xAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    yAxis: {
      type: 'category',
      data: list.map((c) => c.date),
      axisLine: { lineStyle: { color: '#E4E7ED' } },
      axisTick: { show: false },
      axisLabel: { color: '#909399', fontSize: 11 }
    },
    series: [
      {
        ...bar,
        // 每根柱子的颜色由"是否选中"决定，所以 data 里逐项给 itemStyle，
        // 而不是整条 series 一个颜色。
        data: list.map((c) => {
          const linked = isLinkedCohort(c.date)
          const faded = dimmed && !linked
          return {
            value: c.size,
            itemStyle: {
              color: isActiveCohort(c.date) ? '#F56C6C' : '#8E44AD',
              borderRadius: [0, 4, 4, 0],
              opacity: faded ? 0.25 : 1
            }
          }
        })
      }
    ]
  }
})

/** 动态列：点查返回的列名由 SQL 决定，前端不该硬编码一份。 */
function columnsOf(list) {
  if (!Array.isArray(list) || !list.length) return []
  return Object.keys(list[0])
}

const profileRow = computed(() => userData.value?.profile?.[0] || null)
const retentionRow = computed(() => userData.value?.retention?.[0] || null)

async function loadCohort() {
  loadingCohort.value = true
  try {
    const res = await getRetentionCohort({ ...store.windowParams, maxDayN: maxDayN.value })
    cohorts.value = res.data || []
    // 换窗口/换天数后原来选中的队列可能已经不在数据里，留着会显示一个
    // 指向空气的联动条（focusCohort 为 null，条子自己消失，但状态还留着）。
    activeCohort.value = ''
    hoverCohort.value = ''
    errorCohort.value = ''
  } catch (e) {
    errorCohort.value = e?.message || '留存数据加载失败'
    cohorts.value = []
  } finally {
    loadingCohort.value = false
  }
}

async function loadUser() {
  const id = userId.value.trim()
  if (!id) {
    errorUser.value = '请输入用户 ID'
    return
  }
  loadingUser.value = true
  try {
    const res = await getUserOverview(id, { days: days.value, recentOrders: recentOrders.value })
    userData.value = res.data || null
    errorUser.value = ''
  } catch (e) {
    errorUser.value = e?.message || '点查失败'
    userData.value = null
  } finally {
    loadingUser.value = false
  }
}

async function execSql() {
  const s = sql.value.trim()
  if (!s) {
    errorSql.value = '请输入 SQL'
    return
  }
  loadingSql.value = true
  try {
    const res = await runSql(s)
    sqlResult.value = res.data || null
    errorSql.value = ''
  } catch (e) {
    errorSql.value = e?.message || 'SQL 执行失败'
    sqlResult.value = null
  } finally {
    loadingSql.value = false
  }
}

function fillSample(kind) {
  if (kind === 'top') {
    sql.value = 'SELECT user_id, order_cnt, total_amount, rfm_segment\nFROM dws.dws_user_profile\nORDER BY total_amount DESC\nLIMIT 20'
  } else {
    sql.value = 'SELECT dt, pv, order_cnt, pay_cnt, total_amount\nFROM dws.dws_user_daily\nWHERE user_id = \'U0000001\'\nORDER BY dt DESC\nLIMIT 30'
  }
}

onMounted(async () => {
  await store.loadMeta()
  try {
    const res = await getRetentionDays()
    // 服务端列表生效后必须把 maxDayN 校正进这个列表，否则选择器会拿着一个
    // 它提供不了的项（默认 15 vs 服务端的 1/3/7/14/30）。校正要在 loadCohort 之前。
    if (res.data?.length) {
      dayOptions.value = res.data.filter((d) => d > 0)
      maxDayN.value = pickDayN(dayOptions.value)
    }
  } catch { /* 用默认值 */ }
  loadCohort()
})

watch(() => store.windowParams, loadCohort, { deep: true })
</script>

<style scoped>
.page { display: flex; flex-direction: column; }
.mt12 { margin-top: 12px; }
.mt16 { margin-top: 16px; }
.w110 { width: 110px; }
.w130 { width: 130px; }
.w220 { width: 220px; }

.panel-head { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
.head-left { display: flex; align-items: center; gap: 10px; }
.panel-title { font-size: 15px; font-weight: 600; color: #303133; }
.path-tag { letter-spacing: 0.5px; }

.focus-strip {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  padding: 8px 12px;
  margin-bottom: 16px;
  background: #F0F7FF;
  border-radius: 8px;
  font-size: 12px;
  color: #606266;
}
.focus-title { font-weight: 600; color: #303133; }
.focus-metric b { color: #409EFF; }

.slow-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.slow-note {
  font-size: 12px;
  line-height: 1.9;
  color: #909399;
  background: #FDF6EC;
  border-radius: 6px;
  padding: 10px 12px;
  margin-top: 12px;
}
.slow-note code {
  background: rgba(0, 0, 0, 0.05);
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}

.filter-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin-top: 12px; }
.filter-label { font-size: 13px; color: #606266; }

.sub-title { font-size: 13px; font-weight: 600; color: #606266; margin-bottom: 8px; }
.kv :deep(.el-descriptions__label) { width: 108px; font-size: 11px; color: #909399; }
.kv :deep(.el-descriptions__content) { font-size: 12px; }

.sql-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.sql-hint { font-size: 12px; line-height: 1.9; color: #909399; margin-bottom: 10px; }
.sql-hint code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}
.sql-input :deep(textarea) {
  font-family: 'SF Mono', Menlo, Consolas, monospace;
  font-size: 12px;
  line-height: 1.7;
}
.sql-actions { display: flex; align-items: center; gap: 8px; margin-top: 10px; }
.sql-meta { margin-top: 8px; font-size: 12px; color: #909399; line-height: 1.7; }
.sql-echo {
  font-family: 'SF Mono', Menlo, Consolas, monospace;
  font-size: 11px;
  color: #B1B3B8;
}
.footnote { font-size: 12px; line-height: 1.8; color: #909399; }
.footnote code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}
</style>
