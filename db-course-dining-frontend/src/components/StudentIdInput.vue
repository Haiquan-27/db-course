<!-- components/StudentIdInput.vue -->
<template>
  <div class="student-id-area">
    <el-icon><User /></el-icon>
    <span class="dim-label">我的ID</span>
    <el-input
      v-model="localId"
      size="small"
      placeholder="如 t01"
      class="student-id-input"
      :disabled="locked"
      @change="onChange"
    />
    <span v-if="locked" class="lock-badge">🔒 {{ remainingSec }}s</span>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, onUnmounted } from 'vue'
import { User } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import { useStudentIdStore } from '@/stores/studentId'

const store = useStudentIdStore()
const localId = ref(store.id)   // 本地编辑缓冲（锁定时不绑 store.id，避免直接改）
const now = ref(Date.now())
let timer = null

// 锁定/倒计时依赖 now（setInterval 驱动 reactivity）
const locked = computed(() => now.value < store.lockUntil)
const remainingSec = computed(() =>
  locked.value ? Math.max(0, Math.ceil((store.lockUntil - now.value) / 1000)) : 0)

function onChange() {
  // store.set 处理校验 + 锁定；失败回退本地值
  if (store.set(localId.value)) {
    localId.value = store.id
    if (store.id) ElMessage.success(`已设为学生 ${store.id}（锁定 60s）`)
  } else {
    localId.value = store.id   // 校验失败回退
    ElMessage.error('ID 非法（需 ^[a-z0-9_-]+$）')
  }
}

onMounted(() => { timer = setInterval(() => { now.value = Date.now() }, 1000) })
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.student-id-area { display: flex; align-items: center; gap: 4px; }
.dim-label { color: #606266; font-size: 13px; }
.student-id-input { width: 110px; }
.lock-badge { font-size: 12px; color: #e6a23c; white-space: nowrap; }
</style>
