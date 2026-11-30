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
        />
      </el-col>
      <el-col :md="24" :lg="10">
        <ChartPanel
          title="整体转化率趋势"
          subtitle="首步 → 末步的用户留存比，按 dt"
          :option="trendOption"
          :loading="loading"
          :error="error"
          :height="360"
        />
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
        <el-table :data="stepRows" size="small" stripe>
          <el-table-column prop="stepNo" label="步骤" width="70" align="center" />
          <el-table-column prop="stepName" label="步骤名称" min-width="120" />
          <el-table-column label="用户数" width="140" align="right">
            <template #default="{ row }">{{ plainNumber(row.users) }}</template>
          </el-table-column>
          <el-table-column label="单步转化率" width="130" align="right">
            <template #default="{ row }">{{ percent(row.stepRate) }}</template>
          </el-table-column>
          <el-table-column label="整体转化率" width="130" align="right">
            <template #default="{ row }">{{ percent(row.overallRate) }}</template>
          </el-table-column>
          <el-table-column label="本步流失" width="140" align="right">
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
import { getFunnel, getFunnelWindows } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, GRID, PALETTE, TOOLTIP, VALUE_AXIS, compactAxisLabel, emptyOption, lineSeries } from '../../utils/charts'
import { compactNumber, percent, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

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
        data: steps.map((s, i) => ({
          name: `${s.stepNo}. ${s.stepName}`,
          value: Number(s.users || 0),
          itemStyle: { color: PALETTE[i % PALETTE.length] }
        }))
      }
    ]
  }
})

const trendOption = computed(() => {
  if (!rows.value.length) return emptyOption()
  const byDt = new Map()
  for (const r of rows.value) {
    if (!byDt.has(r.dt)) byDt.set(r.dt, [])
    byDt.get(r.dt).push(r)
  }
  const entries = [...byDt.entries()].sort((a, b) => String(a[0]).localeCompare(String(b[0])))
  const dates = entries.map(([dt]) => dt)
  // 末步的 overall_rate 就是"首步 → 末步"的整体转化率。
  const overall = entries.map(([, rs]) => {
    const last = [...rs].sort((a, b) => a.stepNo - b.stepNo).at(-1)
    return Number(last?.overallRate || 0)
  })
  return {
    tooltip: { ...TOOLTIP, valueFormatter: (v) => percent(v) },
    grid: { ...GRID, top: 20 },
    xAxis: { ...CATEGORY_AXIS, data: dates },
    yAxis: {
      ...VALUE_AXIS,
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
