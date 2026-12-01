<template>
  <div class="page">
    <el-card shadow="never" class="filter-card">
      <div class="filter-row">
        <span class="filter-label">投放位 / 页面区域</span>
        <el-select v-model="placement" class="w240" clearable placeholder="全部" @change="load">
          <el-option v-for="p in placements" :key="p" :label="p" :value="p" />
        </el-select>
        <el-button :icon="Refresh" size="small" :loading="loading" @click="load">刷新</el-button>
        <span class="filter-hint">
          坐标先按视口归一化到 0~1 再分桶，所以不同分辨率的点击落在同一个格子里 ——
          否则 1440 宽的屏幕会把所有点击挤在左上角。
        </span>
      </div>
    </el-card>

    <el-row :gutter="16">
      <el-col :md="24" :lg="15">
        <ChartPanel
          title="点击热力网格"
          :subtitle="gridSubtitle"
          :option="heatmapOption"
          :loading="loading"
          :error="error"
          :height="440"
          @chart-click="onCellClick"
          @chart-hover="onCellHover"
        >
          <template #footer>
            <div class="footnote">
              颜色越深 = 点击数越多（色带从浅蓝到深蓝）。<code>dt</code> 锚定区间内最新一天（点击分布是快照不是趋势）。
              点格子可在右侧明细里定位；点右侧某一行，格子上会标出选中框。
              数据来自 Spark 预聚合的 <code>ads_click_grid</code>（MySQL），
              坐标已按视口归一化并分桶。
              不选投放位时，同一格子上的多个投放位先<b>按格子把点击数相加</b>再画 ——
              否则后一个投放位会整片盖住前一个，图上只剩其中一个（<b>去重用户</b>是各投放位
              分别去重后相加，同一用户在同一格点过两个投放位会重复计一次；点击数不受影响）。
            </div>
          </template>
        </ChartPanel>
      </el-col>
      <el-col :md="24" :lg="9">
        <el-card shadow="never" class="table-card" v-loading="loading">
          <template #header>
            <div class="panel-head">
              <span class="panel-title">点击数 Top 格子</span>
              <el-tag size="small" type="info" effect="plain">{{ topCells.length }} / {{ cells.length }} 格</el-tag>
            </div>
          </template>
          <el-alert v-if="error" type="error" :closable="false" show-icon :title="error" />
          <template v-else>
            <div v-if="focusCell" class="focus-strip">
              <span class="focus-title">格子 ({{ focusCell.gridX }}, {{ focusCell.gridY }})</span>
              <span v-if="focusCell.placement" class="focus-metric">{{ focusCell.placement }}</span>
              <span class="focus-metric">点击 <b>{{ plainNumber(focusCell.clicks) }}</b></span>
              <span class="focus-metric">去重用户 <b>{{ plainNumber(focusCell.users) }}</b></span>
              <el-button size="small" type="primary" link @click="clearFocus">清除</el-button>
            </div>
            <el-table
              ref="heatTable"
              :data="topCells"
              size="small"
              stripe
              max-height="400"
              :row-class-name="cellRowClass"
              @row-click="onCellRowClick"
              @cell-mouse-enter="(row) => (hoverCell = row)"
              @cell-mouse-leave="() => (hoverCell = null)"
            >
              <!--
                右侧这张卡在 lg=9（1440 宽下内容区 ~385px）里。四列若按老宽度
                （110+120+100+110=440）会超出容器，最后一列"去重用户"整列被裁掉 ——
                列头和单元格各让一点：两张 min-width 列吃剩余空间，两个数值列定宽。
              -->
              <el-table-column label="位置 (x, y)" min-width="96">
                <template #default="{ row }">({{ row.gridX }}, {{ row.gridY }})</template>
              </el-table-column>
              <el-table-column prop="placement" label="区域" min-width="96" show-overflow-tooltip sortable />
              <el-table-column prop="clicks" label="点击数" width="80" align="right" sortable>
                <template #default="{ row }">{{ plainNumber(row.clicks) }}</template>
              </el-table-column>
              <el-table-column prop="users" label="去重用户" width="88" align="right" sortable>
                <template #default="{ row }">{{ plainNumber(row.users) }}</template>
              </el-table-column>
            </el-table>
          </template>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { computed, nextTick, onMounted, ref, watch } from 'vue'
import { Refresh } from '@element-plus/icons-vue'
import ChartPanel from '../../components/ChartPanel.vue'
import { getHeatmap, getPlacements } from '../../api/analytics'
import { useAnalyticsStore } from '../../stores/analytics'
import { TOOLTIP, emptyOption } from '../../utils/charts'
import { compactNumber, plainNumber } from '../../utils/format'

const store = useAnalyticsStore()

const placement = ref('')
const placements = ref([])
const rows = ref([])
const loading = ref(false)
const error = ref('')

/** 明细交互：图表格子与 Top 表格行双向定位。 */
const activeCell = ref(null)
const hoverCell = ref(null)
const heatTable = ref(null)

function cellKey(row) {
  return `${Number(row.gridX)}|${Number(row.gridY)}`
}

/**
 * 一格一行：`ads_click_grid` 的粒度是 (dt, 投放位, 格子)，一个格子上会有多行。
 *
 * 把 800 行直接喂给热力图是错的 —— 两个投放位落在同 400 个格子上，后一个把前一个
 * 整片盖掉（ECharts 按数据顺序绘制），图上只剩最后一个投放位；而 visualMap 的 max
 * 取的是两者的最大值，于是每个格子都被压到色带最浅的一端，整张图一片浅蓝。
 * 所以先按格子把"这个位置一共被点了多少次"加起来，再画。
 *
 * 点击数相加是精确的；去重用户数各投放位分别去重后相加，同一用户在同一格里
 * 点过两个投放位会重复计一次（页脚里写明，不假装它是精确去重）。
 */
const cells = computed(() => {
  const m = new Map()
  for (const r of rows.value) {
    const k = cellKey(r)
    let c = m.get(k)
    if (!c) {
      c = {
        gridX: Number(r.gridX),
        gridY: Number(r.gridY),
        gridSize: Number(r.gridSize || 0),
        dt: r.dt,
        clicks: 0,
        users: 0,
        placements: [],
        parts: []
      }
      m.set(k, c)
    }
    const clicks = Number(r.clicks || 0)
    const users = Number(r.users || 0)
    c.clicks += clicks
    c.users += users
    if (r.placement) {
      c.placements.push(r.placement)
      c.parts.push({ placement: r.placement, clicks, users })
    }
  }
  return [...m.values()].map((c) => ({ ...c, placement: c.placements.join('、') }))
})

const focusCell = computed(() => {
  if (!activeCell.value) return null
  const a = activeCell.value
  return cells.value.find((r) => r.gridX === Number(a.x) && r.gridY === Number(a.y)) || null
})

function isActiveCell(x, y) {
  const a = activeCell.value
  return !!a && Number(a.x) === Number(x) && Number(a.y) === Number(y)
}

function isMarkedCell(x, y) {
  if (isActiveCell(x, y)) return true
  const h = hoverCell.value
  return !!h && Number(h.gridX) === Number(x) && Number(h.gridY) === Number(y)
}

function onCellClick(p) {
  const v = p?.value
  if (!Array.isArray(v) || v.length < 2) return
  setActiveCell(Number(v[0]), Number(v[1]))
}

function onCellHover(p) {
  const v = p?.value
  if (!Array.isArray(v) || v.length < 2) {
    hoverCell.value = null
    return
  }
  const x = Number(v[0])
  const y = Number(v[1])
  hoverCell.value = cells.value.find((r) => r.gridX === x && r.gridY === y) || null
}

function setActiveCell(x, y) {
  activeCell.value = { x, y }
  const idx = topCells.value.findIndex(
    (r) => Number(r.gridX) === x && Number(r.gridY) === y
  )
  if (idx >= 0) {
    nextTick(() => heatTable.value?.scrollTo({ top: Math.max(0, idx * 36) }))
  }
}

function onCellRowClick(row) {
  activeCell.value = { x: Number(row.gridX), y: Number(row.gridY) }
}

function clearFocus() {
  activeCell.value = null
}

function cellRowClass({ row }) {
  const a = activeCell.value
  if (a && Number(row.gridX) === a.x && Number(row.gridY) === a.y) return 'is-focused'
  const h = hoverCell.value
  if (h && Number(row.gridX) === Number(h.gridX) && Number(row.gridY) === Number(h.gridY)) return 'is-linked'
  return ''
}

const snapshotDt = computed(() => (rows.value.length ? rows.value[0].dt : ''))

/** 格数取响应里的最大值而不是写死 20：改分桶粒度时前端不用跟着改。 */
const gridSize = computed(() => {
  const sizes = rows.value.map((r) => Number(r.gridSize || 0))
  const max = Math.max(0, ...sizes)
  if (max > 0) return max
  const coords = rows.value.flatMap((r) => [Number(r.gridX || 0), Number(r.gridY || 0)])
  return Math.max(0, ...coords) + 1
})

const gridSubtitle = computed(() =>
  snapshotDt.value ? `快照 ${snapshotDt.value} · ${gridSize.value}×${gridSize.value} 网格` : ''
)

const topCells = computed(() =>
  [...cells.value].sort((a, b) => Number(b.clicks || 0) - Number(a.clicks || 0)).slice(0, 50)
)

const heatmapOption = computed(() => {
  if (!cells.value.length) return emptyOption('当前区间没有点击数据')
  const n = gridSize.value || 1
  const data = cells.value.map((r) => {
    const x = Number(r.gridX)
    const y = Number(r.gridY)
    const clicks = Number(r.clicks || 0)
    return {
      value: [x, y, clicks],
      // 选中/悬停的格子画框并标出数字 —— 热力色阶本身分不出"稍亮一点"
      // 的相邻格，靠 visualMap 的对比度找不到你刚才点的是哪一格。
      itemStyle: isMarkedCell(x, y)
        ? {
            borderColor: isActiveCell(x, y) ? '#F56C6C' : '#409EFF',
            borderWidth: 2,
            shadowBlur: 4,
            shadowColor: 'rgba(0,0,0,0.25)'
          }
        : undefined,
      label: isMarkedCell(x, y)
        ? { show: true, formatter: () => compactNumber(clicks), color: '#303133', fontSize: 10, position: 'inside' }
        : { show: false }
    }
  })
  const maxClicks = Math.max(1, ...data.map((d) => d.value[2]))
  /**
   * 色带的下界取**实际最小值**，不是 0。
   *
   * 这与"数值轴必须从 0 起"是两回事，别混：轴的截断会骗人，是因为读者看不到被截掉
   * 的那一段有多长；而 visualMap 会把上下界**明明白白写在图例两端**，读者一眼能看到
   * 色带覆盖 179~256 而不是 0~256。
   *
   * 为什么必须这么做：选"全部"投放位时，同格会把 home_banner（均值 ~206）和
   * home_recommend（均值 ~16）**相加**，于是所有格子都挤在 200 上下 ±15。下界钉 0
   * 的话，这些值只用掉色带最顶上那 20%，而浅蓝→深蓝的色带在深端几乎分不出层次 ——
   * 400 个格子会糊成一片均匀的中蓝，图上读不出任何热点（这正是之前那个
   * "整张图一片浅蓝"的另一半原因：改对了 dimension，但色带下界还钉在 0）。
   */
  const minClicks = Math.min(maxClicks, ...data.map((d) => d.value[2]))
  return {
    tooltip: {
      ...TOOLTIP,
      trigger: 'item',
      formatter: (p) => {
        const [x, y, v] = p.value
        const cell = cells.value.find((r) => r.gridX === x && r.gridY === y)
        const byPlacement = cell && cell.parts.length > 1
          ? cell.parts.map((q) => `<br/>&nbsp;&nbsp;· ${q.placement} ${compactNumber(q.clicks)}`).join('')
          : ''
        return `格子 (${x}, ${y})<br/>点击 ${compactNumber(v)}`
          + (cell?.placement ? `<br/>区域 ${cell.placement}` : '')
          + byPlacement
          + (cell?.users !== undefined ? `<br/>去重用户 ${plainNumber(cell.users)}` : '')
      }
    },
    grid: { left: 44, right: 20, top: 16, bottom: 76 },
    xAxis: {
      type: 'category',
      data: Array.from({ length: n }, (_, i) => i),
      splitArea: { show: true },
      axisLabel: { color: '#909399', fontSize: 10 },
      name: '横向格',
      nameLocation: 'middle',
      nameGap: 26,
      nameTextStyle: { color: '#909399', fontSize: 11 }
    },
    yAxis: {
      type: 'category',
      // inverse：格子 (0,0) 是页面左上角，y 轴向下增长才符合"看页面"的直觉。
      inverse: true,
      data: Array.from({ length: n }, (_, i) => i),
      splitArea: { show: true },
      axisLabel: { color: '#909399', fontSize: 10 },
      name: '纵向格',
      nameLocation: 'middle',
      nameGap: 26,
      nameTextStyle: { color: '#909399', fontSize: 11 }
    },
    visualMap: {
      // 数据是 [x, y, clicks] 三元组。不写 dimension 时 visualMap 默认取第 0 维
      // （格子横坐标）来决定颜色 —— 所有格子都落在色带同一端，整张图一个颜色。
      dimension: 2,
      seriesIndex: 0,
      // 下界取数据最小值（见上面的 minClicks）；图例两端会把真实上下界写出来，
      // 所以这不是"截断"，是把色带用在有信息的那一段上。
      min: minClicks,
      max: maxClicks,
      calculable: true,
      orient: 'horizontal',
      left: 'center',
      bottom: 6,
      itemWidth: 12,
      itemHeight: 90,
      textStyle: { fontSize: 11, color: '#909399' },
      inRange: {
        color: ['#EBF3FF', '#A8CCFF', '#5C9DFF', '#2F7BE8', '#1B4FA8']
      }
    },
    series: [
      {
        name: '点击数',
        type: 'heatmap',
        data,
        label: { show: false },
        itemStyle: { borderColor: '#fff', borderWidth: 1 },
        emphasis: { itemStyle: { shadowBlur: 6, shadowColor: 'rgba(0,0,0,0.3)' } }
      }
    ]
  }
})

async function load() {
  loading.value = true
  try {
    const params = { ...store.windowParams }
    if (placement.value) params.placement = placement.value
    const [heat, place] = await Promise.all([
      getHeatmap(params),
      getPlacements(store.windowParams)
    ])
    rows.value = heat.data || []
    placements.value = place.data || []
    activeCell.value = null
    hoverCell.value = null
    error.value = ''
  } catch (e) {
    error.value = e?.message || '热力数据加载失败'
    rows.value = []
  } finally {
    loading.value = false
  }
}

onMounted(async () => {
  await store.loadMeta()
  load()
})

watch(() => store.windowParams, load, { deep: true })
</script>

<style scoped>
.page { display: flex; flex-direction: column; }
.filter-card { border-radius: 10px; border: 1px solid #EBEEF5; margin-bottom: 16px; }
.filter-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.filter-label { font-size: 13px; color: #606266; font-weight: 500; }
.filter-hint { font-size: 12px; color: #909399; line-height: 1.6; max-width: 620px; }
.w240 { width: 240px; }
.table-card { border-radius: 10px; border: 1px solid #EBEEF5; }
.panel-head { display: flex; align-items: center; justify-content: space-between; }
.panel-title { font-size: 15px; font-weight: 600; color: #303133; }
.focus-strip {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  padding: 8px 10px;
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
.footnote { font-size: 12px; line-height: 1.8; color: #909399; }
.footnote code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}
</style>
