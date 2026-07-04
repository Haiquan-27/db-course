<!-- views/BenchmarkStress.vue -->
<template>
  <div class="benchmark-stress">
    <h2>人群包/推荐 压测控制</h2>
    <div class="ctrl-row">
      <span>目标学生：</span>
      <el-input v-model="sid" style="width:140px" placeholder="如 t01" />
      <span class="dim-label">目标 QPS：</span>
      <el-input-number v-model="cfg.qps" :min="1" :max="500" :step="10" size="small" />
      <span class="dim-label">并发旅程：</span>
      <el-input-number v-model="cfg.concurrency" :min="1" :max="100" :step="1" size="small" />
      <span class="dim-label">时长(秒)：</span>
      <el-input-number v-model="cfg.durationSec" :min="0" :max="3600" :step="10" size="small" placeholder="0=不限" />
      <el-button type="success" @click="start" :disabled="running">启动压测</el-button>
      <el-button type="danger"  @click="stop"  :disabled="!running">停止</el-button>
      <el-button @click="refresh">刷新状态</el-button>
    </div>
    <div class="status" v-if="status">
      <p>运行中：{{ status.running ? '是' : '否' }}</p>
      <p>并发：{{ status.activeJourneys }} | QPS：{{ status.qps }} | 已完成旅程：{{ status.journeys }}</p>
      <p>剩余时间：{{ status.remainingSec == null ? '不限' : status.remainingSec + ' s' }}</p>
      <p>错误数：{{ status.errors }}</p>
    </div>
    <p class="hint">
      填学生 ID：生成器带 <code>X-Student-Id</code> 产流，crowd-api 按该学生在顶栏切换器（DbBackendTabs）里设的默认路由，压垮对应实现。<br/>
      <strong>留空学生 ID</strong>：生成器不带 <code>X-Student-Id</code>，crowd-api 走【公共默认】后端、dining-api 写【固定库】——即压测<strong>老师的无前缀表</strong>（不带 <code>&lt;id&gt;</code> 前缀的表）。
    </p>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import { ElMessage } from 'element-plus'
import { useStudentIdStore } from '../stores/studentId'
import { startStress, stopStress, stressStatus } from '../api/generator'
const sidStore = useStudentIdStore()
const sid = ref(sidStore.id || '')
const cfg = ref({ qps: 20, concurrency: 10, durationSec: 60 })
const running = ref(false)
const status = ref(null)
let timer = null
async function start() {
  // 学生 ID 可留空：留空时生成器不带 X-Student-Id，crowd-api 走【公共默认】后端、
  // dining-api 写【固定库】——即压测老师的无前缀表（不带 <id> 前缀的表）。
  // 填了 ID 则压该学生按切换器（顶栏 DbBackendTabs）设定的默认后端实现。
  // 三参数与 studentId 正交：qps=令牌桶上限、concurrency=worker 数、durationSec=到点自动停（0/空=不限）。
  const id = (sid.value || '').trim()
  const target = id || '老师/公共表（无 <id> 前缀）'
  try {
    await startStress(id, { qps: cfg.value.qps, concurrency: cfg.value.concurrency, durationSec: cfg.value.durationSec })
    running.value = true
    ElMessage.success(`已启动压测 → ${target}`)
    refresh()
  } catch (e) { ElMessage.error('启动失败') }
}
async function stop() {
  try { await stopStress(); running.value = false; ElMessage.success('已停止') }
  catch (e) { ElMessage.error('停止失败') }
}
async function refresh() {
  try { status.value = (await stressStatus()).data; running.value = !!status.value.running } catch (e) {}
}
onMounted(() => { refresh(); timer = setInterval(refresh, 3000) })
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.benchmark-stress { padding: 20px; max-width: 1000px; margin: 0 auto; }
h2 { margin-bottom: 16px; }
.ctrl-row { display: flex; align-items: center; gap: 8px; margin-bottom: 20px; flex-wrap: wrap; }
.status { background: #f5f7fa; border-radius: 8px; padding: 16px; margin-bottom: 16px; }
.status p { margin: 6px 0; }
.hint { color: #909399; font-size: 13px; margin-top: 12px; line-height: 1.6; }
.dim-label { color: #606266; font-size: 13px; margin-left: 4px; }
</style>
