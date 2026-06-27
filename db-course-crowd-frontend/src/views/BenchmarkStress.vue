<!-- views/BenchmarkStress.vue -->
<template>
  <div class="benchmark-stress">
    <h2>人群包/推荐 压测控制</h2>
    <div class="ctrl-row">
      <span>目标学生：</span>
      <el-input v-model="sid" style="width:140px" placeholder="如 t01" />
      <el-button type="success" @click="start" :disabled="running">启动压测</el-button>
      <el-button type="danger"  @click="stop"  :disabled="!running">停止</el-button>
      <el-button @click="refresh">刷新状态</el-button>
    </div>
    <div class="status" v-if="status">
      <p>运行中：{{ status.running ? '是' : '否' }}</p>
      <p>并发：{{ status.activeJourneys }} | QPS：{{ status.qps }} | 已完成旅程：{{ status.journeys }}</p>
      <p>错误数：{{ status.errors }}</p>
    </div>
    <p class="hint">启动后，生成器以该学生 ID 产流，crowd-api 按学生在切换器里设的默认路由，压垮对应实现。</p>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import { ElMessage } from 'element-plus'
import { useStudentIdStore } from '../stores/studentId'
import { startStress, stopStress, stressStatus } from '../api/generator'
const sidStore = useStudentIdStore()
const sid = ref(sidStore.id || '')
const running = ref(false)
const status = ref(null)
let timer = null
async function start() {
  if (!sid.value) { ElMessage.warning('填学生 ID'); return }
  try { await startStress(sid.value); running.value = true; ElMessage.success('已启动'); refresh() }
  catch (e) { ElMessage.error('启动失败') }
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
</style>
