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
        />
      </el-col>
      <el-col :md="24" :lg="10">
        <ChartPanel
          title="各区间占比"
          subtitle="同一个窗口口径，占比之和为 100%"
          :option="pieOption"
          :loading="loading"
          :error="error"
          :height="340"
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
      <el-table v-else :data="rows" size="small" stripe>
        <el-table-column prop="bucketOrder" label="#" width="60" align="center" />
        <el-table-column prop="bucket" label="区间" min-width="140" />
        <el-table-column label="用户数" width="140" align="right">
          <template #default="{ row }">{{ plainNumber(row.users) }}</template>
        </el-table-column>
        <el-table-column label="占比" width="120" align="right">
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

const barOption = computed(() => {
  if (!sorted.value.length) return emptyOption()
  return {
    tooltip: {
      ...TOOLTIP,
      formatter: (ps) => {
        const p = ps[0]
        const r = sorted.value[p.dataIndex]
        return `${r.bucket}<br/>用户数 ${compactNumber(r.users)}<br/>占比 ${percent(r.ratio)}`
      }
    },
    grid: { left: 56, right: 24, top: 24, bottom: 56 },
    xAxis: {
      ...CATEGORY_AXIS,
      boundaryGap: true,
      data: sorted.value.map((r) => r.bucket),
      axisLabel: { ...CATEGORY_AXIS.axisLabel, interval: 0, rotate: sorted.value.length > 8 ? 30 : 0 }
    },
    yAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    series: [barSeries('用户数', sorted.value.map((r) => Number(r.users || 0)), 0)]
  }
})

const pieOption = computed(() => {
  if (!sorted.value.length) return emptyOption()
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
        data: sorted.value.map((r, i) => ({
          name: r.bucket,
          value: Number(r.users || 0),
          itemStyle: { color: hexToRgba(PALETTE[i % PALETTE.length], 0.92) }
        }))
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
.footnote { margin-top: 12px; font-size: 12px; line-height: 1.8; color: #909399; }
</style>
