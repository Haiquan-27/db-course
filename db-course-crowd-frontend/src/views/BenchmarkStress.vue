<template>
  <div class="benchmark-stress-page">
    <el-card class="form-card">
      <template #header>
        <span>流量染色压测</span>
      </template>
      <el-form :model="form" label-width="120px">
        <el-form-item label="Backend">
          <el-select v-model="form.backend" placeholder="选择 backend">
            <el-option v-for="b in BACKENDS" :key="b.value" :label="b.label" :value="b.value" />
          </el-select>
        </el-form-item>
        <el-form-item label="Iterations">
          <el-input-number v-model="form.iterations" :min="1" :max="1000" :step="10" />
        </el-form-item>
        <el-form-item v-if="form.backend && !form.backend.startsWith('rec-')" label="Crowd ID">
          <el-input v-model="form.crowd_id" placeholder="crowd_xxx" />
        </el-form-item>
        <el-form-item v-if="form.backend && form.backend.startsWith('rec-')" label="User ID">
          <el-input v-model="form.user_id" placeholder="u_xxx" />
        </el-form-item>
        <el-form-item>
          <el-button type="primary" :loading="loading" @click="onSubmit">开始压测</el-button>
        </el-form-item>
      </el-form>
    </el-card>

    <el-card v-if="result" class="result-card">
      <template #header>
        <span>结果 - {{ result.backend }}</span>
      </template>
      <el-row :gutter="20">
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.p50_ms.toFixed(2) }}</div><div class="stat-label">P50 (ms)</div></div></el-col>
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.p95_ms.toFixed(2) }}</div><div class="stat-label">P95 (ms)</div></div></el-col>
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.p99_ms.toFixed(2) }}</div><div class="stat-label">P99 (ms)</div></div></el-col>
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.errors }}/{{ result.iterations }}</div><div class="stat-label">错误数</div></div></el-col>
      </el-row>
      <el-descriptions :column="3" border style="margin-top: 16px">
        <el-descriptions-item label="Min">{{ result.min_ms.toFixed(2) }} ms</el-descriptions-item>
        <el-descriptions-item label="Max">{{ result.max_ms.toFixed(2) }} ms</el-descriptions-item>
        <el-descriptions-item label="Avg">{{ result.avg_ms.toFixed(2) }} ms</el-descriptions-item>
        <el-descriptions-item label="Stddev">{{ result.stddev_ms.toFixed(2) }} ms</el-descriptions-item>
      </el-descriptions>
      <el-divider />
      <h4>延迟分布直方图</h4>
      <div v-for="(count, bucket) in result.histogram" :key="bucket" class="hist-row">
        <span class="hist-bucket">{{ bucket }}</span>
        <el-progress :percentage="result.iterations ? Math.round(count * 100 / result.iterations) : 0" :show-text="true" />
        <span class="hist-count">{{ count }}</span>
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { ref, reactive } from 'vue'
import { ElMessage } from 'element-plus'
import { stressBenchmark } from '../api/benchmark'

const BACKENDS = [
  { value: 'crowd-hbase', label: 'Crowd - HBase' },
  { value: 'graph-neo4j', label: 'Graph - Neo4j' },
  { value: 'ad-mongo', label: 'Ad Creative - MongoDB' }
]

const form = reactive({
  backend: 'crowd-hbase',
  iterations: 100,
  crowd_id: '',
  user_id: ''
})

const loading = ref(false)
const result = ref(null)

async function onSubmit() {
  if (!form.backend) {
    ElMessage.warning('请选择 backend')
    return
  }
  loading.value = true
  result.value = null
  try {
    const payload = { iterations: form.iterations }
    if (form.backend.startsWith('rec-')) {
      payload.user_id = form.user_id
    } else {
      payload.crowd_id = form.crowd_id
    }
    const res = await stressBenchmark(form.backend, payload)
    if (res.data.code === 0) {
      result.value = res.data.data
      if (result.value.errors === result.value.iterations) {
        ElMessage.warning(`压测完成，但全部 ${result.value.iterations} 次请求均失败。请确认该存储后端服务已启动且数据已就绪。`)
      } else if (result.value.errors > 0) {
        ElMessage.warning(`压测完成: ${result.value.iterations} 次中有 ${result.value.errors} 次失败`)
      } else {
        ElMessage.success(`压测完成: ${result.value.iterations} 次`)
      }
    } else {
      ElMessage.error(res.data.message)
    }
  } catch (e) {
    ElMessage.error('压测失败: ' + (e?.response?.data?.message || e.message))
  } finally {
    loading.value = false
  }
}
</script>

<style scoped>
.benchmark-stress-page { padding: 20px; max-width: 1200px; margin: 0 auto; }
.form-card, .result-card { margin-bottom: 20px; }
.stat { text-align: center; padding: 16px; background: #f5f7fa; border-radius: 8px; }
.stat-value { font-size: 28px; font-weight: 700; color: #409EFF; }
.stat-label { font-size: 13px; color: #909399; margin-top: 4px; }
.hist-row { display: flex; align-items: center; gap: 12px; margin: 8px 0; }
.hist-bucket { width: 100px; font-family: monospace; }
.hist-count { width: 50px; text-align: right; }
</style>
