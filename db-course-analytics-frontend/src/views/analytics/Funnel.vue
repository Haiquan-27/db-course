<template>
  <div class="page">
    <el-card shadow="never" class="filter-card">
      <div class="filter-row">
        <span class="filter-label">归因窗口</span>
        <el-select v-model="windowDays" class="w160" @change="load">
          <el-option v-for="w in windowOptions" :key="w" :label="`${w} 天`" :value="w" />
        </el-select>
        <span class="filter-hint">
          窗口 = 从第一步开始，最多允许多少天内走完后续步骤。窗口越大转化率越高
          （同一批用户有更多时间走完），所以比较转化率时窗口必须固定。
        </span>
      </div>
    </el-card>

    <el-row :gutter="16">
      <el-col :md="24" :lg="14">
        <ChartPanel
          title="注册 → 登录 → 浏览 → 下单 → 支付"
          :subtitle="snapshot ? `快照日期 ${snapshot.dt}（区间内最新一天）` : '区间内最新一天'"
          :option="funnelOption"
          :loading="loading"
          :error="error"
          :height="360"
          @chart-click="onFunnelClick"
          @chart-hover="onFunnelHover"
        >
          <template #extra>
            <el-tag v-if="focusStepRow" size="small" type="primary" effect="plain">
              已选中第 {{ focusStepRow.stepNo }} 步 · {{ focusStepRow.stepName }}
              <span class="tag-clear" @click="clearFocus">×</span>
            </el-tag>
          </template>
        </ChartPanel>
      </el-col>
      <el-col :md="24" :lg="10">
        <ChartPanel
          title="整体转化率趋势"
          subtitle="首步 → 末步的用户留存比，按 dt"
          :option="trendOption"
          :loading="loading"
          :error="error"
          :height="360"
        >
          <template #extra>
            <AxisScaleSwitch v-model="trendScale" />
          </template>
          <template #footer>
            <div class="footnote">
              纵轴默认<b>从 0 起</b>。当前窗口内整体转化率{{ trendRangeText }}，
              从 0 起是一条平线 —— 那说明"没有趋势"，本身就是结论；
              "按数据缩放"能看清它在窄区间里怎么动，但那样的起伏是被放大的。
            </div>
          </template>
        </ChartPanel>
      </el-col>
    </el-row>

    <el-card shadow="never" class="table-card mt16" v-loading="loading">
      <template #header>
        <div class="panel-head">
          <span class="panel-title">逐步明细</span>
          <el-tag size="small" type="info" effect="plain">
            用户数沿步骤单调不增 —— 这是链式交集（S<sub>k</sub> = S<sub>k-1</sub> ∩ T<sub>k</sub>）的结果
          </el-tag>
        </div>
      </template>
      <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
      <template v-else>
        <div v-if="focusStepRow" class="focus-strip">
          <span class="focus-title">第 {{ focusStepRow.stepNo }} 步 · {{ focusStepRow.stepName }}</span>
          <span class="focus-metric">用户数 <b>{{ plainNumber(focusStepRow.users) }}</b></span>
          <span class="focus-metric">较上一步转化 <b>{{ percent(focusStepRow.stepRate) }}</b></span>
          <span class="focus-metric">整体转化 <b>{{ percent(focusStepRow.overallRate) }}</b></span>
          <span class="focus-metric focus-loss">
            本步流失 <b>{{ focusStepRow.lost === null ? '-' : plainNumber(focusStepRow.lost) }}</b>
          </span>
          <el-button size="small" type="primary" link @click="clearFocus">清除选中</el-button>
        </div>
        <el-table
          :data="stepRows"
          size="small"
          stripe
          :row-class-name="stepRowClass"
          @row-click="onStepRowClick"
          @cell-mouse-enter="(row) => (hoverStep = Number(row.stepNo))"
          @cell-mouse-leave="() => (hoverStep = null)"
        >
          <el-table-column prop="stepNo" label="步骤" width="70" align="center" sortable />
          <el-table-column prop="stepName" label="步骤名称" min-width="120" sortable />
          <el-table-column prop="users" label="用户数" width="140" align="right" sortable>
            <template #default="{ row }">{{ plainNumber(row.users) }}</template>
          </el-table-column>
          <el-table-column prop="stepRate" label="单步转化率" width="130" align="right" sortable>
            <template #default="{ row }">{{ percent(row.stepRate) }}</template>
          </el-table-column>
          <el-table-column prop="overallRate" label="整体转化率" width="130" align="right" sortable>
            <template #default="{ row }">{{ percent(row.overallRate) }}</template>
          </el-table-column>
          <el-table-column prop="lost" label="本步流失" width="140" align="right" sortable>
            <template #default="{ row }">
              <span :class="{ 'lost-strong': row.lost > 0 }">
                {{ row.lost === null ? '-' : plainNumber(row.lost) }}
              </span>
            </template>
          </el-table-column>
        </el-table>

        <div class="footnote">
          <b>口径：</b>第 2 步的 <code>login</code> 事件由 DWD 派生（每个用户每天一条），
          判定条件 = 当天有会话（按 <code>session_id</code> 去重）的用户，也就是活跃用户；
          "支付" = <code>orders.pay_time</code> 非空（不是 <code>status='paid'</code>）。
          步骤 1 是<strong>截至当日已注册的全部用户</strong>（不是当日新注册），所以首步用户数
          远大于当日 DAU —— 漏斗看的是"注册用户里有多少人走完后续步骤"，DAU 是另一个口径。
        </div>
      </template>
    </el-card>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import ChartPanel from '../../components/ChartPanel.vue'
import AxisScaleSwitch from '../../components/AxisScaleSwitch.vue'
import { getFunnel, getFunnelWindows } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, PALETTE, TOOLTIP, VALUE_AXIS, axisRange, compactAxisLabel, emptyOption, hexToRgba, lineSeries } from '../../utils/charts'
import { compactNumber, percent, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

/** 转化率趋势的纵轴口径，默认从 0 起（见 `axisRange`）。 */
const trendScale = ref('zero')

const windowDays = ref(7)
const windowOptions = ref([1, 3, 7, 14, 30])
const rows = ref([])
const loading = ref(false)
const error = ref('')

/** 区间内最新的那一天 —— 漏斗是快照口径，不是趋势。 */
const snapshot = computed(() => {
  const dts = [...new Set(rows.value.map((r) => r.dt))].sort()
  const dt = dts.at(-1)
  if (!dt) return null
  return { dt, steps: rows.value.filter((r) => r.dt === dt).sort((a, b) => a.stepNo - b.stepNo) }
})

const stepRows = computed(() => {
  const steps = snapshot.value?.steps || []
  return steps.map((s, i) => {
    const prev = i === 0 ? null : Number(steps[i - 1].users || 0)
    const cur = Number(s.users || 0)
    return { ...s, lost: prev === null ? null : Math.max(0, prev - cur) }
  })
})

/** 明细交互：选中某一步（点漏斗或点表格行），另一处跟着高亮。 */
const focusStep = ref(null)
const hoverStep = ref(null)

const focusStepRow = computed(() =>
  stepRows.value.find((s) => Number(s.stepNo) === Number(focusStep.value)) || null
)

function onFunnelClick(p) {
  const steps = snapshot.value?.steps || []
  const s = steps[p?.dataIndex]
  if (s) focusStep.value = Number(s.stepNo)
}

function onFunnelHover(p) {
  const steps = snapshot.value?.steps || []
  hoverStep.value = p ? Number(steps[p.dataIndex]?.stepNo) : null
}

function onStepRowClick(row) {
  focusStep.value = Number(row.stepNo)
}

function clearFocus() {
  focusStep.value = null
}

function stepRowClass({ row }) {
  if (focusStep.value !== null && Number(row.stepNo) === Number(focusStep.value)) return 'is-focused'
  if (hoverStep.value !== null && Number(row.stepNo) === Number(hoverStep.value)) return 'is-linked'
  return ''
}

const funnelOption = computed(() => {
  const steps = snapshot.value?.steps || []
  if (!steps.length) return emptyOption()
  return {
    tooltip: {
      ...TOOLTIP,
      trigger: 'item',
      formatter: (p) => {
        const s = steps[p.dataIndex]
        return `${s.stepName}<br/>用户数 ${compactNumber(s.users)}`
          + `<br/>单步转化率 ${percent(s.stepRate)}`
          + `<br/>整体转化率 ${percent(s.overallRate)}`
      }
    },
    series: [
      {
        type: 'funnel',
        left: '8%',
        right: '8%',
        top: 16,
        bottom: 16,
        minSize: '22%',
        sort: 'descending',
        gap: 4,
        label: {
          show: true,
          position: 'inside',
          formatter: (p) => `${p.name}\n${compactNumber(p.value)}`,
          color: '#fff',
          fontSize: 12,
          lineHeight: 16
        },
        itemStyle: { borderWidth: 0 },
        emphasis: { label: { fontSize: 13, fontWeight: 'bold' } },
        data: steps.map((s, i) => {
          const selected = focusStep.value !== null && Number(s.stepNo) === Number(focusStep.value)
          const faded = focusStep.value !== null && !selected
          return {
            name: `${s.stepNo}. ${s.stepName}`,
            value: Number(s.users || 0),
            // 选中一步时其余淡出：漏斗本来就窄，靠加粗很难看出"点的是哪一层"。
            itemStyle: {
              color: faded ? hexToRgba(PALETTE[i % PALETTE.length], 0.32) : PALETTE[i % PALETTE.length],
              borderWidth: selected ? 2 : 0,
              borderColor: '#fff'
            }
          }
        })
      }
    ]
  }
})

/**
 * 整体转化率序列（按 dt 升序）。趋势图和它的脚注读同一份 —— 脚注里再抄一遍口径，
 * 抄出来的那份早晚会跟数据走散（下面 trendRangeText 的由来）。
 */
const overallTrend = computed(() => {
  if (!rows.value.length) return { dates: [], overall: [] }
  const byDt = new Map()
  for (const r of rows.value) {
    if (!byDt.has(r.dt)) byDt.set(r.dt, [])
    byDt.get(r.dt).push(r)
  }
  const entries = [...byDt.entries()].sort((a, b) => String(a[0]).localeCompare(String(b[0])))
  // 末步的 overall_rate 就是"首步 → 末步"的整体转化率。
  const overall = entries.map(([, rs]) => {
    const last = [...rs].sort((a, b) => a.stepNo - b.stepNo).at(-1)
    return Number(last?.overallRate || 0)
  })
  return { dates: entries.map(([dt]) => dt), overall }
})

/**
 * 脚注里报的区间必须**从数据算**，不能写死。
 *
 * 这里原来写的是"15%~25%"，而首步是累计注册用户（100 万）、末步是支付 ——
 * 当前口径实测在 38%~39%，脚注和图上那条线差着 15 个百分点，读者只会以为图是错的。
 * 区间随窗口/数据滑动，写死的数字没有能一直对的那天。
 */
const trendRangeText = computed(() => {
  const list = overallTrend.value.overall.filter((v) => Number.isFinite(v))
  if (!list.length) return ''
  const lo = Math.min(...list)
  const hi = Math.max(...list)
  const mid = list.reduce((s, v) => s + v, 0) / list.length
  // 波动小到读不出区间时，报一个数比报一个 0.05 个百分点宽的区间更清楚。
  return hi - lo < 0.005 ? `稳定在 ${percent(mid)} 上下` : `在 ${percent(lo)}~${percent(hi)} 之间波动`
})

const trendOption = computed(() => {
  const { dates, overall } = overallTrend.value
  if (!dates.length) return emptyOption()
  // 口径由开关决定。从 0 起时把上界交给 ECharts（`max: null`），它挑的刻度
  // 一定在 100% 以内；贴合数据时钉住 1（100%）这个上界，别让轴超过它。
  const range = axisRange(overall, trendScale.value)
  return {
    tooltip: { ...TOOLTIP, valueFormatter: (v) => percent(v) },
    grid: { ...GRID, top: 20 },
    xAxis: { ...CATEGORY_AXIS, data: dates },
    yAxis: {
      ...VALUE_AXIS,
      min: range.min,
      max: range.max === null ? null : Math.min(1, range.max),
      axisLabel: { ...VALUE_AXIS.axisLabel, formatter: (v) => (Number(v) * 100).toFixed(1) + '%' }
    },
    series: [lineSeries('整体转化率', overall, 3, { area: true })]
  }
})

async function load() {
  loading.value = true
  try {
    const res = await getFunnel({ ...store.windowParams, window: windowDays.value })
    rows.value = res.data || []
    // 窗口一变，步骤口径也变；旧的选中步骤保留下来会指向另一批数字。
    focusStep.value = null
    hoverStep.value = null
    error.value = ''
  } catch (e) {
    error.value = e?.message || '漏斗数据加载失败'
    rows.value = []
  } finally {
    loading.value = false
  }
}

onMounted(async () => {
  await store.loadMeta()
  if (store.funnelWindows.length) {
    windowOptions.value = store.funnelWindows
    if (!store.funnelWindows.includes(windowDays.value)) {
      windowDays.value = store.funnelWindows[0]
    }
  }
  load()
})

watch(() => store.windowParams, load, { deep: true })
</script>

<style scoped>
.page { display: flex; flex-direction: column; }
.filter-card { border-radius: 10px; border: 1px solid #EBEEF5; margin-bottom: 16px; }
.filter-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.filter-label { font-size: 13px; color: #606266; font-weight: 500; }
.filter-hint { font-size: 12px; color: #909399; line-height: 1.6; max-width: 640px; }
.w160 { width: 160px; }
.mt16 { margin-top: 16px; }
.table-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.panel-head { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
.panel-title { font-size: 15px; font-weight: 600; color: #303133; }
.lost-strong { color: #F56C6C; font-weight: 600; }
.tag-clear {
  margin-left: 4px;
  cursor: pointer;
  font-weight: 700;
  color: #909399;
}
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
.focus-loss b { color: #F56C6C; }
:deep(.el-table .is-focused) td { background: #ECF5FF !important; }
:deep(.el-table .is-linked) td { background: #F5F7FA !important; }
.footnote {
  margin-top: 12px;
  font-size: 12px;
  line-height: 1.8;
  color: #909399;
}
.footnote code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}
</style>
