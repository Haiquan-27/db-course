<template>
  <div
    class="stat-card"
    :style="{ background: `linear-gradient(135deg, ${color}18 0%, ${color}08 100%)`, borderLeft: `4px solid ${color}` }"
  >
    <div class="stat-card-top">
      <el-icon :size="36" :color="color" class="stat-icon">
        <component :is="iconComponent" />
      </el-icon>
      <div class="stat-info">
        <div class="stat-label">{{ label }}</div>
        <div class="stat-value" :style="{ color }">{{ formattedValue }}</div>
      </div>
    </div>
    <div class="stat-card-bottom">
      <span class="stat-change" :class="changeClass">
        <el-icon :size="12">
          <Top v-if="isUp" />
          <Bottom v-if="isDown" />
        </el-icon>
        {{ changeText }}
      </span>
      <span class="stat-compare">较昨日</span>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, watch, shallowRef, markRaw } from 'vue'
import { Top, Bottom } from '@element-plus/icons-vue'

const props = defineProps({
  icon: { type: [String, Object], default: null },
  label: { type: String, default: '' },
  value: { type: Number, default: 0 },
  change: { type: String, default: '' },
  color: { type: String, default: '#409EFF' }
})

const displayValue = ref(0)
const isUp = computed(() => props.change?.startsWith('+'))
const isDown = computed(() => props.change?.startsWith('-'))
const changeText = computed(() => props.change?.replace(/^[+-]/, '') || '')
const changeClass = computed(() => isUp.value ? 'up' : isDown.value ? 'down' : '')

const iconComponent = shallowRef(null)

// Resolve icon component from string name if needed
import * as ElementPlusIconsVue from '@element-plus/icons-vue'
if (typeof props.icon === 'string' && ElementPlusIconsVue[props.icon]) {
  iconComponent.value = markRaw(ElementPlusIconsVue[props.icon])
} else {
  iconComponent.value = props.icon ? markRaw(props.icon) : null
}

const formattedValue = computed(() => {
  const v = displayValue.value
  if (!Number.isFinite(v)) return '0'
  if (v >= 1e8) return (v / 1e8).toFixed(1) + '亿'
  if (v >= 1e4) return (v / 1e4).toFixed(1) + '万'
  return v.toLocaleString()
})

function animateTo(target) {
  const numTarget = typeof target === 'number' && Number.isFinite(target) ? target : 0
  if (!Number.isFinite(displayValue.value)) displayValue.value = 0
  const duration = 1600
  const start = performance.now()
  const from = displayValue.value

  function frame(now) {
    const t = Math.min((now - start) / duration, 1)
    const ease = 1 - Math.pow(1 - t, 3)
    displayValue.value = Math.round(from + (numTarget - from) * ease)
    if (t < 1) requestAnimationFrame(frame)
  }
  requestAnimationFrame(frame)
}

watch(() => props.value, (nv) => {
  animateTo(nv)
}, { immediate: true })
</script>

<style scoped>
.stat-card {
  border-radius: 12px;
  padding: 20px 24px;
  transition: all 0.3s ease;
  cursor: default;
  box-shadow: 0 2px 12px rgba(0,0,0,0.04);
}
.stat-card:hover {
  transform: translateY(-2px);
  box-shadow: 0 6px 24px rgba(0,0,0,0.08);
}
.stat-card-top {
  display: flex;
  align-items: flex-start;
  gap: 16px;
}
.stat-icon {
  flex-shrink: 0;
  margin-top: 2px;
}
.stat-info {
  flex: 1;
  min-width: 0;
}
.stat-label {
  font-size: 14px;
  color: #606266;
  margin-bottom: 6px;
  font-weight: 500;
}
.stat-value {
  font-size: 28px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
  line-height: 1.2;
}
.stat-card-bottom {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-top: 12px;
  padding-top: 12px;
  border-top: 1px solid rgba(0,0,0,0.04);
}
.stat-change {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  font-size: 13px;
  font-weight: 600;
  padding: 2px 8px;
  border-radius: 4px;
}
.stat-change.up {
  color: #67C23A;
  background: rgba(103,194,58,0.1);
}
.stat-change.down {
  color: #F56C6C;
  background: rgba(245,108,108,0.1);
}
.stat-compare {
  font-size: 12px;
  color: #909399;
}
</style>
