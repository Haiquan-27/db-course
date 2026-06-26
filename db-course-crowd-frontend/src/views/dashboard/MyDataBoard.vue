<template>
  <div class="dashboard">
    <div class="dashboard-header">
      <div>
        <h1 class="dashboard-title">我的数据量</h1>
        <p class="dashboard-subtitle">
          提交作业后，这里聚合你在各存储里灌入/处理的数据量。
          <span v-if="sid.hasId" class="id-badge">ID: {{ sid.id }}</span>
        </p>
      </div>
      <div class="header-controls">
        <span class="refresh-text">{{ autoRefresh }}s 后刷新</span>
        <el-button size="small" :icon="Refresh" circle @click="refreshAll" />
      </div>
    </div>

    <!-- 未输入 ID 提示 -->
    <el-empty v-if="!sid.hasId" description="请在顶部输入你的 ID（如 t01）后查看数据量" />

    <template v-else>
      <!-- Stat Cards -->
      <el-row :gutter="16" class="stat-row">
        <el-col :xs="24" :sm="12" :md="6" v-for="card in statCards" :key="card.label">
          <StatCard
            :icon="card.icon"
            :label="card.label"
            :value="card.value"
            :color="card.color"
          />
        </el-col>
      </el-row>

      <!-- Trend Chart (近 7 天作业产出) -->
      <el-row :gutter="16" class="chart-row">
        <el-col :span="24">
          <el-card shadow="never" class="dash-card">
            <template #header>
              <div class="card-header"><span>近 7 天作业数据量趋势</span></div>
            </template>
            <div class="chart-area">
              <VChart :option="trendOption" autoresize style="height: 280px" />
            </div>
          </el-card>
        </el-col>
      </el-row>

      <!-- 各存储明细 -->
      <el-row :gutter="16" class="chart-row">
        <el-col :span="24">
          <el-card shadow="never" class="dash-card">
            <template #header><div class="card-header"><span>各存储数据量明细</span></div></template>
            <el-table :data="storeRows" stripe>
              <el-table-column prop="store" label="存储" width="120" />
              <el-table-column prop="metric" label="指标" />
              <el-table-column prop="value" label="数值" width="180">
                <template #default="{ row }">
                  <span :class="{ na: row.na }">{{ row.value }}</span>
                </template>
              </el-table-column>
              <el-table-column prop="where" label="位置 / 说明" />
            </el-table>
          </el-card>
        </el-col>
      </el-row>

      <div v-if="myData.error" class="err-tip">
        <el-alert :title="myData.error" type="warning" show-icon :closable="false" />
      </div>
    </template>
  </div>
</template>

<script setup>
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { Refresh } from '@element-plus/icons-vue'
import { useStudentIdStore } from '../../stores/studentId'
import { useMyDataStore } from '../../stores/myData'
import StatCard from '../../components/StatCard.vue'
import VChart from 'vue-echarts'

const sid = useStudentIdStore()
const myData = useMyDataStore()
const autoRefresh = ref(30)
let timer = null

function fmt(n) {
  if (n === null || n === undefined || n < 0) return 'N/A'
  if (n >= 1e8) return (n / 1e8).toFixed(2) + ' 亿'
  if (n >= 1e4) return (n / 1e4).toFixed(2) + ' 万'
  return String(n)
}
function fmtBytes(b) {
  if (b === null || b === undefined || b < 0) return 'N/A'
  if (b >= 1 << 30) return (b / (1 << 30)).toFixed(2) + ' GB'
  if (b >= 1 << 20) return (b / (1 << 20)).toFixed(2) + ' MB'
  if (b >= 1 << 10) return (b / (1 << 10)).toFixed(2) + ' KB'
  return b + ' B'
}

const statCards = computed(() => {
  const s = myData.stats || {}
  return [
    { label: '今日事件', value: fmt(s.today_events), color: '#409eff' },
    { label: '人群包数', value: fmt(s.crowd_count), color: '#67c23a' },
    { label: '人群总用户', value: fmt(s.total_users_in_crowds), color: '#e6a23c' },
    { label: 'HDFS 占用', value: fmtBytes(s.hdfs_bytes), color: '#f56c6c' }
  ]
})

const trendOption = computed(() => ({
  tooltip: { trigger: 'axis' },
  legend: { data: ['输入行数', '输出行数', '作业次数'] },
  grid: { left: 50, right: 30, top: 40, bottom: 40 },
  xAxis: { type: 'category', data: myData.trend.map(p => p.date) },
  yAxis: [
    { type: 'value', name: '行数' },
    { type: 'value', name: '次数' }
  ],
  series: [
    { name: '输入行数', type: 'line', smooth: true, areaStyle: {}, data: myData.trend.map(p => p.input_rows || 0) },
    { name: '输出行数', type: 'line', smooth: true, areaStyle: {}, data: myData.trend.map(p => p.output_rows || 0) },
    { name: '作业次数', type: 'bar', yAxisIndex: 1, data: myData.trend.map(p => p.job_runs || 0) }
  ]
}))

const storeRows = computed(() => {
  const b = myData.byStore || {}
  const s = myData.stats || {}
  const rows = []
  if (b.mysql) rows.push({ store: 'MySQL', metric: '人群包数', value: fmt(b.mysql.crowd_count), where: b.mysql.db })
  if (b.hbase) rows.push({ store: 'HBase', metric: '人群总用户', value: fmt(b.hbase.user_count), where: b.hbase.note })
  if (b.hdfs) rows.push({ store: 'HDFS', metric: '占用空间', value: b.hdfs.gb >= 0 ? b.hdfs.gb + ' GB' : 'N/A', where: b.hdfs.path, na: b.hdfs.gb < 0 })
  if (b.kafka) rows.push({ store: 'Kafka', metric: '历史消息数', value: fmt(b.kafka.offset), where: 'topic: ' + b.kafka.topic, na: b.kafka.offset < 0 })
  if (b.redis) rows.push({ store: 'Redis', metric: '今日事件', value: fmt(b.redis.today), where: 'key: ' + b.redis.key, na: b.redis.today < 0 })
  rows.push({ store: 'Flink', metric: '今日处理', value: fmt(s.flink_processed_today), where: 't_job_run_stats (flink*)', na: s.flink_processed_today < 0 })
  return rows
})

async function refreshAll() {
  await myData.fetchAll()
}
function tick() {
  autoRefresh.value--
  if (autoRefresh.value <= 0) {
    autoRefresh.value = 30
    refreshAll()
  }
}
onMounted(() => {
  refreshAll()
  timer = setInterval(tick, 1000)
})
onUnmounted(() => { if (timer) clearInterval(timer) })
</script>

<style scoped>
.dashboard { padding: 16px; }
.dashboard-header { display: flex; justify-content: space-between; align-items: flex-start; margin-bottom: 16px; }
.dashboard-title { margin: 0; font-size: 22px; }
.dashboard-subtitle { margin: 4px 0 0; color: #909399; font-size: 13px; }
.id-badge { display: inline-block; margin-left: 8px; padding: 1px 8px; background: #ecf5ff; color: #409eff; border-radius: 4px; font-size: 12px; font-family: monospace; }
.header-controls { display: flex; align-items: center; gap: 8px; }
.refresh-text { color: #909399; font-size: 12px; }
.stat-row { margin-bottom: 16px; }
.chart-row { margin-bottom: 16px; }
.dash-card { border-radius: 8px; }
.card-header { font-weight: 600; }
.chart-area { height: 280px; }
.err-tip { margin-top: 16px; }
.na { color: #c0c4cc; }
</style>
