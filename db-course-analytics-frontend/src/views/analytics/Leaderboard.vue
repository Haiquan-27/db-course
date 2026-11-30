<template>
  <div class="page">
    <el-card shadow="never" class="filter-card">
      <div class="filter-row">
        <span class="filter-label">榜单</span>
        <el-select v-model="board" class="w260" @change="onBoardChange">
          <el-option
            v-for="b in store.boards"
            :key="b.board"
            :label="b.boardCn || b.board"
            :value="b.board"
          >
            <span>{{ b.boardCn || b.board }}</span>
            <span class="opt-sub">{{ b.board }}</span>
          </el-option>
        </el-select>

        <span class="filter-label">周期</span>
        <el-select v-model="period" class="w120" @change="onPeriodChange">
          <el-option label="日榜" value="day" />
          <el-option label="周榜" value="week" />
          <el-option label="月榜" value="month" />
        </el-select>

        <span class="filter-label">期次</span>
        <el-select v-model="dt" class="w180" clearable placeholder="最新一期" @change="load">
          <el-option v-for="d in dates" :key="d" :label="periodLabel(d)" :value="d" />
        </el-select>

        <span class="filter-label">Top N</span>
        <el-select v-model="topN" class="w110" @change="load">
          <el-option v-for="n in [10, 20, 50, 100]" :key="n" :label="n" :value="n" />
        </el-select>
      </div>
      <div class="filter-hint">
        {{ periodHint }}
      </div>
    </el-card>

    <el-row :gutter="16">
      <el-col :md="24" :lg="14">
        <ChartPanel
          :title="boardTitle"
          :subtitle="dt ? `期次 ${dt}` : ''"
          :option="barOption"
          :loading="loading"
          :error="error"
          :height="380"
        />
      </el-col>
      <el-col :md="24" :lg="10">
        <el-card shadow="never" class="table-card" v-loading="loading">
          <template #header>
            <div class="panel-head">
              <span class="panel-title">榜单明细</span>
              <el-tag size="small" type="info" effect="plain">{{ rows.length }} 项</el-tag>
            </div>
          </template>
          <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
          <el-table v-else :data="rows" size="small" stripe max-height="380">
            <el-table-column label="名次" width="72" align="center">
              <template #default="{ row }">
                <span class="rank-badge" :class="rankClass(row.rank)">{{ row.rank }}</span>
              </template>
            </el-table-column>
            <el-table-column label="变化" width="86" align="center">
              <template #default="{ row }">
                <span class="delta" :class="deltaClass(row)">
                  <el-icon v-if="row.rankDelta > 0"><Top /></el-icon>
                  <el-icon v-else-if="row.rankDelta < 0"><Bottom /></el-icon>
                  {{ rankDeltaText(row.rankDelta) }}
                </span>
              </template>
            </el-table-column>
            <el-table-column prop="dimName" label="维度项" min-width="150" show-overflow-tooltip />
            <el-table-column label="指标值" width="140" align="right">
              <template #default="{ row }">
                {{ plainNumber(row.metricValue, metricDigits) }}
                <span class="unit">{{ row.metricUnit || boardMeta?.metricUnit || '' }}</span>
              </template>
            </el-table-column>
          </el-table>
        </el-card>
      </el-col>
    </el-row>

    <el-card shadow="never" class="footnote-card mt16">
      <div class="footnote">
        <b>名次变化由服务端算好（<code>rank_delta = prev_rank - rank</code>），前端不重算。</b>
        前端重算的版本在"上一期这个人不在榜上"时会得到 null 参与减法，
        结果是"整列变成 null"或"新上榜被显示成下降 N 名"。空值表示<b>新上榜</b>，
        0 表示持平，两者是不同的含义。
        <br />
        周榜的期次 dt 是那一周的<b>周一</b>、月榜是 1 号 —— 所以"上周的榜单"
        不能按"今天是几号减 7 天"算，那个日期在 ADS 里根本不存在，
        查询会返回空。这里由服务端解析期次并在响应里回显。
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { computed, onMounted, ref } from 'vue'
import { Bottom, Top } from '@element-plus/icons-vue'
import ChartPanel from '../../components/ChartPanel.vue'
import { getLeaderboard } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, TOOLTIP, VALUE_AXIS, barSeries, compactAxisLabel, emptyOption } from '../../utils/charts'
import { plainNumber, rankDeltaText } from '../../utils/format'

const store = useAnalyticsStore()

const board = ref('user_amount')
const period = ref('week')
const dt = ref('')
const topN = ref(20)

const rows = ref([])
const dates = ref([])
const loading = ref(false)
const error = ref('')

const boardMeta = computed(() => (store.boards || []).find((b) => b.board === board.value) || null)
const boardTitle = computed(() => boardMeta.value?.boardCn || board.value)

const periodHint = computed(() => {
  if (period.value === 'week') return '周榜的期次日期是那一周的周一。'
  if (period.value === 'month') return '月榜的期次日期是该月 1 号。'
  return '日榜的期次日期就是当天（T+1，UTC 切分区）。'
})

/** 金额类指标显示两位小数，计数类显示整数。 */
const metricDigits = computed(() => {
  const unit = boardMeta.value?.metricUnit || rows.value[0]?.metricUnit || ''
  return unit.includes('元') ? 2 : 0
})

function periodLabel(d) {
  if (period.value === 'week') return `${d} 起那一周`
  if (period.value === 'month') return `${String(d).slice(0, 7)}`
  return d
}

function rankClass(rank) {
  const n = Number(rank)
  if (n === 1) return 'gold'
  if (n === 2) return 'silver'
  if (n === 3) return 'bronze'
  return ''
}

function deltaClass(row) {
  if (row.rankDelta === null || row.rankDelta === undefined) return 'is-new'
  const d = Number(row.rankDelta)
  if (d > 0) return 'is-up'
  if (d < 0) return 'is-down'
  return 'is-flat'
}

const barOption = computed(() => {
  if (!rows.value.length) return emptyOption()
  const top = rows.value.slice(0, Math.min(15, rows.value.length)).reverse()
  const unit = boardMeta.value?.metricUnit || ''
  return {
    tooltip: {
      ...TOOLTIP,
      trigger: 'item',
      formatter: (p) => {
        const r = top[p.dataIndex]
        return `#${r.rank} ${r.dimName}<br/>${plainNumber(r.metricValue, metricDigits.value)} ${unit}`
      }
    },
    grid: { left: 8, right: 70, top: 10, bottom: 8, containLabel: true },
    xAxis: { ...VALUE_AXIS, axisLabel: { ...VALUE_AXIS.axisLabel, formatter: compactAxisLabel } },
    yAxis: {
      type: 'category',
      data: top.map((r) => `#${r.rank} ${r.dimName}`),
      axisLine: { lineStyle: { color: '#E4E7ED' } },
      axisTick: { show: false },
      axisLabel: { color: '#606266', fontSize: 11 }
    },
    series: [barSeries(boardTitle.value, top.map((r) => Number(r.metricValue || 0)), 0, { horizontal: true })]
  }
})

async function load() {
  loading.value = true
  try {
    const params = { board: board.value, period: period.value, topN: topN.value }
    if (dt.value) params.dt = dt.value
    const res = await getLeaderboard(params)
    const data = res.data || {}
    rows.value = data.rows || []
    dates.value = data.dates || []
    // 服务端解析出来的期次回显到选择器上：不传 dt 时前端并不知道用了哪一期。
    dt.value = data.dt || ''
    error.value = ''
  } catch (e) {
    error.value = e?.message || '榜单加载失败'
    rows.value = []
  } finally {
    loading.value = false
  }
}

function onBoardChange() {
  dt.value = ''
  load()
}

function onPeriodChange() {
  dt.value = ''
  load()
}

onMounted(async () => {
  await store.loadMeta()
  if (!store.boards.some((b) => b.board === board.value) && store.boards.length) {
    board.value = store.boards[0].board
  }
  load()
})
</script>

<style scoped>
.page { display: flex; flex-direction: column; }
.filter-card { border-radius: 10px; border: 1px solid #EBEEF5; margin-bottom: 16px; }
.filter-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.filter-label { font-size: 13px; color: #606266; font-weight: 500; }
.filter-hint { margin-top: 10px; font-size: 12px; color: #909399; line-height: 1.6; }
.w110 { width: 110px; }
.w120 { width: 120px; }
.w180 { width: 180px; }
.w260 { width: 260px; }
.opt-sub { float: right; color: #C0C4CC; font-size: 11px; margin-left: 12px; }
.mt16 { margin-top: 16px; }
.table-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.panel-head { display: flex; align-items: center; justify-content: space-between; }
.panel-title { font-size: 15px; font-weight: 600; color: #303133; }
.footnote-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.footnote { font-size: 12px; line-height: 1.9; color: #909399; }
.footnote code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}

.rank-badge {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 26px;
  height: 26px;
  border-radius: 50%;
  font-size: 12px;
  font-weight: 700;
  background: #F2F3F5;
  color: #606266;
}
.rank-badge.gold { background: linear-gradient(135deg, #FFD666, #E6A23C); color: #fff; }
.rank-badge.silver { background: linear-gradient(135deg, #E4E7ED, #B1B3B8); color: #fff; }
.rank-badge.bronze { background: linear-gradient(135deg, #E8B58D, #C17F4A); color: #fff; }

.delta { display: inline-flex; align-items: center; gap: 2px; font-size: 12px; font-weight: 600; }
.delta.is-up { color: #67C23A; }
.delta.is-down { color: #F56C6C; }
.delta.is-new { color: #409EFF; }
.delta.is-flat { color: #C0C4CC; font-weight: 400; }
.unit { color: #909399; font-size: 11px; margin-left: 2px; }
</style>
