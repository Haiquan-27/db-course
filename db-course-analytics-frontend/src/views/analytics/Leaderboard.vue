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
        <!--
          顶栏那个日期区间是全局的，但排行榜的接口按 board/period/dt 取"期次"，
          根本没有 from/to 参数（见 LeaderboardController）。不说明的话，用户改了
          顶栏区间、这页纹丝不动，会以为页面坏了。
        -->
        <span class="hint-window">
          本页取的是<b>期次</b>（周榜一期=一周），不读顶栏的查询窗口 —— 改顶栏区间不会影响这里。
        </span>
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
          :note="chartNote"
          :height="380"
          @chart-click="onBarClick"
          @chart-hover="onBarHover"
        />
      </el-col>
      <el-col :md="24" :lg="10">
        <el-card shadow="never" class="table-card" v-loading="loading">
          <template #header>
            <div class="panel-head">
              <span class="panel-title">榜单明细</span>
              <div class="head-tools">
                <el-input
                  v-model="keyword"
                  size="small"
                  clearable
                  placeholder="搜索维度项"
                  class="w160"
                />
                <el-tag size="small" type="info" effect="plain">
                  {{ displayRows.length }} / {{ rows.length }} 项
                </el-tag>
              </div>
            </div>
          </template>
          <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
          <el-table
            v-else
            ref="lbTable"
            :data="displayRows"
            size="small"
            stripe
            max-height="380"
            :row-class-name="rowClass"
            @row-click="onRowClick"
            @cell-mouse-enter="(row) => (hoverRank = Number(row.rank))"
            @cell-mouse-leave="() => (hoverRank = null)"
          >
            <!--
              四列的宽度之和必须塞进卡片内容区。lg=10 那一列在 1440 宽下量到 ~435px，
              原来 72+86+150+140=448 超出 13px：最后一列的"元"被裁掉，而外层是
              overflow-x: hidden，横向滚动条不出现（scrollLeft 设了也是 0）——
              被裁的内容不是"要滚一下"，是永远看不见。现在是 64+76+140+132=412。
              改宽度时把四个数加起来再比一次 435。
            -->
            <el-table-column label="名次" width="64" align="center" prop="rank" sortable>
              <template #default="{ row }">
                <span class="rank-badge" :class="rankClass(row.rank)">{{ row.rank }}</span>
              </template>
            </el-table-column>
            <el-table-column label="变化" width="76" align="center" prop="rankDelta" sortable>
              <template #default="{ row }">
                <!-- rankDeltaText 本身已经带 ↑/↓，再放一个图标会变成 "↑ ↑34"。 -->
                <span class="delta" :class="deltaClass(row)">{{ rankDeltaText(row.rankDelta) }}</span>
              </template>
            </el-table-column>
            <el-table-column prop="dimName" label="维度项" min-width="140" show-overflow-tooltip sortable />
            <el-table-column prop="metricValue" label="指标值" width="132" align="right" sortable>
              <template #default="{ row }">
                {{ plainNumber(row.metricValue, metricDigits) }}
                <span class="unit">{{ row.metricUnit || boardMeta?.metricUnit || '' }}</span>
              </template>
            </el-table-column>
          </el-table>
          <div v-if="focusRow" class="focus-strip">
            <span class="focus-title">#{{ focusRow.rank }} {{ focusRow.dimName }}</span>
            <span class="focus-metric">
              {{ plainNumber(focusRow.metricValue, metricDigits) }}
              {{ focusRow.metricUnit || boardMeta?.metricUnit || '' }}
            </span>
            <span class="focus-metric">名次变化 {{ rankDeltaText(focusRow.rankDelta) }}</span>
            <el-button size="small" type="primary" link @click="clearFocus">清除</el-button>
          </div>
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
import { computed, nextTick, onMounted, ref } from 'vue'
import ChartPanel from '../../components/ChartPanel.vue'
import { getLeaderboard } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { CATEGORY_AXIS, TOOLTIP, VALUE_AXIS, barSeries, compactAxisLabel, emptyOption, hexToRgba, PALETTE } from '../../utils/charts'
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

/** 明细交互：关键字筛选 + 图表/表格双向选中。 */
const keyword = ref('')
const activeRank = ref(null)
const hoverRank = ref(null)
const lbTable = ref(null)

const displayRows = computed(() => {
  const k = keyword.value.trim().toLowerCase()
  if (!k) return rows.value
  return rows.value.filter((r) => String(r.dimName || '').toLowerCase().includes(k))
})

const focusRow = computed(() =>
  rows.value.find((r) => Number(r.rank) === Number(activeRank.value)) || null
)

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

/** 图上只画前 15（横向柱再多就读不清了），数组反向让第 1 名在最上面。 */
const chartTop = computed(() =>
  displayRows.value.slice(0, Math.min(15, displayRows.value.length)).reverse()
)

const chartNote = computed(() => {
  const r = focusRow.value
  if (!r || Number(r.rank) <= 15) return ''
  if (!displayRows.value.some((x) => Number(x.rank) === Number(r.rank))) return ''
  return `已选中 #${r.rank} ${r.dimName}，它不在前 15 名的柱图里，明细已定位到该行。`
})

const barOption = computed(() => {
  if (!displayRows.value.length) return emptyOption()
  const top = chartTop.value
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
    series: [
      {
        ...barSeries(boardTitle.value, [], 0, { horizontal: true }),
        // 选中一行之后其余柱淡出：Top15 相邻名次的值常常只差几个百分点。
        data: top.map((r) => {
          const active = activeRank.value !== null && Number(r.rank) === Number(activeRank.value)
          const faded = activeRank.value !== null && !active
          return {
            value: Number(r.metricValue || 0),
            itemStyle: {
              color: faded ? hexToRgba(PALETTE[0], 0.3) : PALETTE[0],
              borderColor: active ? '#F56C6C' : 'transparent',
              borderWidth: active ? 2 : 0,
              borderRadius: [0, 4, 4, 0]
            }
          }
        })
      }
    ]
  }
})

function onBarClick(p) {
  const r = chartTop.value[p?.dataIndex]
  if (!r) return
  activeRank.value = Number(r.rank)
  scrollToRank(r.rank)
}

function onBarHover(p) {
  const r = p ? chartTop.value[p.dataIndex] : null
  hoverRank.value = r ? Number(r.rank) : null
}

function onRowClick(row) {
  activeRank.value = Number(row.rank)
}

function clearFocus() {
  activeRank.value = null
}

function rowClass({ row }) {
  if (activeRank.value !== null && Number(row.rank) === Number(activeRank.value)) return 'is-focused'
  if (hoverRank.value !== null && Number(row.rank) === Number(hoverRank.value)) return 'is-linked'
  return ''
}

/** 图只画前 15，表格里有 Top100；点柱子要能把表格滚到那一行。 */
function scrollToRank(rank) {
  const idx = displayRows.value.findIndex((r) => Number(r.rank) === Number(rank))
  if (idx < 0) return
  nextTick(() => lbTable.value?.scrollTo({ top: Math.max(0, idx * 36) }))
}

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
    keyword.value = ''
    activeRank.value = null
    hoverRank.value = null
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
.hint-window { display: block; margin-top: 2px; color: #C0C4CC; }
.hint-window b { color: #909399; }
.w110 { width: 110px; }
.w120 { width: 120px; }
.w160 { width: 160px; }
.w180 { width: 180px; }
.w260 { width: 260px; }
.opt-sub { float: right; color: #C0C4CC; font-size: 11px; margin-left: 12px; }
.mt16 { margin-top: 16px; }
.head-tools { display: flex; align-items: center; gap: 8px; }
.focus-strip {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 14px;
  margin-top: 10px;
  padding: 8px 10px;
  background: #F0F7FF;
  border-radius: 6px;
  font-size: 12px;
  color: #606266;
}
.focus-title { font-weight: 600; color: #303133; }
.focus-metric b { color: #409EFF; }
:deep(.el-table .is-focused) td { background: #ECF5FF !important; }
:deep(.el-table .is-linked) td { background: #F5F7FA !important; }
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
