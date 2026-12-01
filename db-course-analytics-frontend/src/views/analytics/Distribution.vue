<template>
  <div class="page">
    <el-card shadow="never" class="filter-card">
      <div class="filter-row">
        <span class="filter-label">分析主体</span>
        <el-select v-model="subject" class="w160" @change="onSubjectChange">
          <el-option v-for="s in subjects" :key="s" :label="s === 'user' ? '用户' : s" :value="s" />
        </el-select>

        <span class="filter-label">维度</span>
        <el-select v-model="dimension" class="w260" placeholder="选择维度" @change="load">
          <el-option
            v-for="d in dimensionOptions"
            :key="d.dimension"
            :label="d.dimensionCn || d.dimension"
            :value="d.dimension"
          >
            <span>{{ d.dimensionCn || d.dimension }}</span>
            <span class="opt-sub">{{ d.dimension }}</span>
          </el-option>
        </el-select>

        <span class="filter-label">统计窗口</span>
        <el-select v-model="windowDays" class="w140" @change="load">
          <el-option v-for="w in windowOptions" :key="w" :label="`近 ${w} 天`" :value="w" />
        </el-select>

        <el-button :icon="Refresh" size="small" @click="load" :loading="loading">刷新</el-button>
      </div>
      <div v-if="currentDimension?.remark" class="filter-hint">
        {{ currentDimension.remark }}
      </div>
    </el-card>

    <el-row :gutter="16">
      <el-col :md="24" :lg="14">
        <ChartPanel
          :title="`按 ${currentDimension?.dimensionCn || dimension || '区间'} 的用户分布`"
          :subtitle="snapshotDt ? `快照日期 ${snapshotDt} · 窗口 ${windowDays} 天` : ''"
          :option="barOption"
          :loading="loading"
          :error="error"
          :height="340"
          @chart-click="onBarClick"
          @chart-hover="onBarHover"
        />
      </el-col>
      <el-col :md="24" :lg="10">
        <ChartPanel
          title="各区间占比"
          subtitle="点扇区可在下方明细里定位该区间"
          :option="pieOption"
          :loading="loading"
          :error="error"
          :height="340"
          @chart-click="onBarClick"
          @chart-hover="onBarHover"
        />
      </el-col>
    </el-row>

    <el-card shadow="never" class="table-card mt16" v-loading="loading">
      <template #header>
        <div class="panel-head">
          <span class="panel-title">区间明细</span>
          <el-tag size="small" type="info" effect="plain">按 bucket_order 升序</el-tag>
        </div>
      </template>
      <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
      <template v-else>
        <div v-if="focusRow" class="focus-strip">
          <span class="focus-title">{{ focusRow.bucket }}</span>
          <span class="focus-metric">用户数 <b>{{ plainNumber(focusRow.users) }}</b></span>
          <span class="focus-metric">占比 <b>{{ percent(focusRow.ratio) }}</b></span>
          <span class="focus-metric">区间序号 <b>{{ focusRow.bucketOrder }}</b></span>
          <el-button size="small" type="primary" link @click="clearFocus">清除选中</el-button>
        </div>
        <el-table
          :data="sorted"
          size="small"
          stripe
          :row-class-name="bucketRowClass"
          @row-click="onBucketRowClick"
          @cell-mouse-enter="(row) => (hoverBucket = row.bucket)"
          @cell-mouse-leave="() => (hoverBucket = '')"
        >
          <el-table-column prop="bucketOrder" label="#" width="60" align="center" sortable />
          <el-table-column prop="bucket" label="区间" min-width="140" sortable />
          <el-table-column prop="users" label="用户数" width="140" align="right" sortable>
            <template #default="{ row }">{{ plainNumber(row.users) }}</template>
          </el-table-column>
          <el-table-column prop="ratio" label="占比" width="120" align="right" sortable>
            <template #default="{ row }">{{ percent(row.ratio) }}</template>
          </el-table-column>
          <el-table-column label="占比条" min-width="180">
            <template #default="{ row }">
              <el-progress
                :percentage="Math.min(100, Number(row.ratio || 0) * 100)"
                :show-text="false"
                :stroke-width="10"
              />
            </template>
          </el-table-column>
        </el-table>
      </template>

      <div class="footnote">
        <b>排序用 bucket_order，不能用 bucket 字符串</b> —— "8" 按字典序小于 "4"，
        直接排字符串会把区间顺序打乱（图看着没错、数据是错的，最容易漏掉的一类问题）。
        另外这是一个<b>跨日快照</b>而非趋势：窗口指标本身随时间滑动，
        把它画成按天的曲线会得到一个"每天都在变但不是趋势"的假趋势，
        所以这里锚定区间内最新的 dt。
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import { Refresh } from '@element-plus/icons-vue'
import ChartPanel from '../../components/ChartPanel.vue'
import { getDistribution, getDistributionWindows } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, PALETTE, TOOLTIP, VALUE_AXIS, barSeries, compactAxisLabel, emptyOption, hexToRgba } from '../../utils/charts'
import { compactNumber, percent, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

const subject = ref('user')
const dimension = ref('')
const windowDays = ref(30)
const windowOptions = ref([7, 30, 90, 365])

const rows = ref([])
const loading = ref(false)
const error = ref('')

const subjects = computed(() => {
  const s = new Set((store.dimensions || []).map((d) => d.subject))
  return s.size ? [...s] : ['user']
})

const dimensionOptions = computed(() =>
  (store.dimensions || []).filter((d) => !subject.value || d.subject === subject.value)
)

const currentDimension = computed(() =>
  (store.dimensions || []).find((d) => d.dimension === dimension.value) || null
)

const snapshotDt = computed(() => (rows.value.length ? rows.value[0].dt : ''))

/** 后端已经按 bucket_order 排好；这里再排一次是防御性的，不依赖响应顺序。 */
const sorted = computed(() => [...rows.value].sort((a, b) => Number(a.bucketOrder) - Number(b.bucketOrder)))

/**
 * 画图用的行：去掉用户数为 0 的桶。
 *
 * 窗口是 30 天时，"30天以上"这个桶必然为 0（它的条件是 active_days > 30）。
 * 留在柱图里就是一根没有高度、却占着一个刻度和一个图例项的柱子，看着像
 * "这个区间没人" —— 其实是"这个窗口不可能有这个区间"。表格仍保留全量，
 * 因为明细表的意义之一就是把 0 明确写出来。
 * 图与表的 dataIndex 也因此必须基于 chartRows，否则点第一根柱子会选中错的桶。
 */
const chartRows = computed(() => sorted.value.filter((r) => Number(r.users || 0) > 0))

/** 明细交互：柱/扇区与表格行双向高亮。 */
const activeBucket = ref('')
const hoverBucket = ref('')

const focusRow = computed(() => sorted.value.find((r) => r.bucket === activeBucket.value) || null)

function onBarClick(p) {
  const r = chartRows.value[p?.dataIndex]
  if (r) activeBucket.value = r.bucket
}

function onBarHover(p) {
  const r = p ? chartRows.value[p.dataIndex] : null
  hoverBucket.value = r ? r.bucket : ''
}

function onBucketRowClick(row) {
  activeBucket.value = row.bucket
}

function clearFocus() {
  activeBucket.value = ''
}

function bucketRowClass({ row }) {
  if (activeBucket.value && row.bucket === activeBucket.value) return 'is-focused'
  if (hoverBucket.value && row.bucket === hoverBucket.value) return 'is-linked'
  return ''
}

const barOption = computed(() => {
  if (!chartRows.value.length) return emptyOption()
  return {
    tooltip: {
      ...TOOLTIP,
      formatter: (ps) => {
        const p = ps[0]
        const r = chartRows.value[p.dataIndex]
        return `${r.bucket}<br/>用户数 ${compactNumber(r.users)}<br/>占比 ${percent(r.ratio)}`
      }
    },
    grid: { left: 56, right: 24, top: 24, bottom: 56 },
    xAxis: {
      ...CATEGORY_AXIS,
      boundaryGap: true,
      data: chartRows.value.map((r) => r.bucket),
      axisLabel: { ...CATEGORY_AXIS.axisLabel, interval: 0, rotate: chartRows.value.length > 8 ? 30 : 0 }
    },
    yAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    series: [
      {
        ...barSeries('用户数', [], 0),
        // 选中某个区间后其余淡出 —— 柱条之间差得不多，靠边框粗细看不出焦点。
        data: chartRows.value.map((r) => {
          const active = activeBucket.value && r.bucket === activeBucket.value
          const faded = activeBucket.value && !active
          return {
            value: Number(r.users || 0),
            itemStyle: {
              color: faded ? hexToRgba(PALETTE[0], 0.35) : PALETTE[0],
              borderColor: active ? '#F56C6C' : 'transparent',
              borderWidth: active ? 2 : 0,
              borderRadius: [4, 4, 0, 0]
            }
          }
        })
      }
    ]
  }
})

const pieOption = computed(() => {
  if (!chartRows.value.length) return emptyOption()
  return {
    tooltip: { ...TOOLTIP, trigger: 'item', formatter: (p) => `${p.name}<br/>${p.value} (${p.percent}%)` },
    legend: {
      bottom: 0,
      icon: 'circle',
      itemWidth: 8,
      itemHeight: 8,
      textStyle: { fontSize: 11, color: '#606266' },
      type: 'scroll'
    },
    series: [
      {
        type: 'pie',
        radius: ['42%', '66%'],
        center: ['50%', '44%'],
        avoidLabelOverlap: true,
        itemStyle: { borderColor: '#fff', borderWidth: 2 },
        label: { show: false },
        data: chartRows.value.map((r, i) => {
          const active = activeBucket.value && r.bucket === activeBucket.value
          const faded = activeBucket.value && !active
          const base = PALETTE[i % PALETTE.length]
          return {
            name: r.bucket,
            value: Number(r.users || 0),
            itemStyle: {
              color: hexToRgba(base, faded ? 0.35 : 0.92),
              borderColor: active ? '#F56C6C' : '#fff',
              borderWidth: active ? 3 : 2
            }
          }
        })
      }
    ]
  }
})

function onSubjectChange() {
  // 换了主体之后原来的维度多半不存在了，清空让用户重选，而不是留一个查不出东西的旧值。
  dimension.value = ''
  rows.value = []
}

async function load() {
  if (!dimension.value) {
    rows.value = []
    return
  }
  loading.value = true
  try {
    const res = await getDistribution({
      ...store.windowParams,
      subject: subject.value,
      dimension: dimension.value,
      window: windowDays.value
    })
    rows.value = res.data || []
    activeBucket.value = ''
    hoverBucket.value = ''
    error.value = ''
  } catch (e) {
    error.value = e?.message || '分布数据加载失败'
    rows.value = []
  } finally {
    loading.value = false
  }
}

onMounted(async () => {
  await store.loadMeta()
  try {
    const res = await getDistributionWindows()
    if (res.data?.length) windowOptions.value = res.data
  } catch { /* 用默认窗口列表即可，不阻塞页面 */ }
  // 默认选第一个维度：空白页面需要用户先猜一步才知道能看什么。
  if (dimensionOptions.value.length) {
    dimension.value = dimensionOptions.value[0].dimension
    subject.value = dimensionOptions.value[0].subject
    load()
  }
})

watch(() => store.windowParams, load, { deep: true })
</script>

<style scoped>
.page { display: flex; flex-direction: column; }
.filter-card { border-radius: 10px; border: 1px solid #EBEEF5; margin-bottom: 16px; }
.filter-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.filter-label { font-size: 13px; color: #606266; font-weight: 500; }
.filter-hint { margin-top: 10px; font-size: 12px; color: #909399; line-height: 1.6; }
.w140 { width: 140px; }
.w160 { width: 160px; }
.w260 { width: 260px; }
.opt-sub { float: right; color: #C0C4CC; font-size: 11px; margin-left: 12px; }
.mt16 { margin-top: 16px; }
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
.footnote { margin-top: 12px; font-size: 12px; line-height: 1.8; color: #909399; }
</style>
