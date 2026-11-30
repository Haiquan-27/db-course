<template>
  <div
    class="stat-card"
    :style="{ background: `linear-gradient(135deg, ${color}18 0%, ${color}08 100%)`, borderLeft: `4px solid ${color}` }"
  >
    <div class="stat-card-top">
      <el-icon v-if="iconComponent" :size="34" :color="color" class="stat-icon">
        <component :is="iconComponent" />
      </el-icon>
      <div class="stat-info">
        <div class="stat-label">
          {{ label }}
          <el-tooltip v-if="hint" :content="hint" placement="top">
            <el-icon class="stat-hint"><QuestionFilled /></el-icon>
          </el-tooltip>
        </div>
        <div class="stat-value" :style="{ color }">
          <span class="stat-value-text">{{ displayText }}</span>
          <span v-if="unit" class="stat-unit">{{ unit }}</span>
        </div>
      </div>
    </div>

    <!--
      没有变化率时整行不渲染。留一个空的"较昨日"比留白更糟：看起来像数据缺失。
      （趋势区间只取了一天时就会出现这种情况。）
    -->
    <div v-if="change" class="stat-card-bottom">
      <span class="stat-change" :class="changeClass">
        <el-icon :size="12">
          <Top v-if="isUp" />
          <Bottom v-if="isDown" />
        </el-icon>
        {{ changeText }}
      </span>
      <span class="stat-compare">{{ compareLabel }}</span>
    </div>
  </div>
</template>

<script setup>
import { computed, markRaw, ref, shallowRef, watch } from 'vue'
import { Bottom, QuestionFilled, Top } from '@element-plus/icons-vue'
import * as ElementPlusIconsVue from '@element-plus/icons-vue'
import { compactNumber, money, percent } from '../utils/format'

/**
 * 指标卡。
 *
 * value 的原值参与动画（从 0 滚上去），但**显示文本由 formatter 决定** ——
 * 金额、百分比、人数量级不能用同一种写法，所以格式化留在调用方手里，
 * 而不是在组件里按字段名猜。
 */
const props = defineProps({
  icon: { type: [String, Object], default: null },
  label: { type: String, default: '' },
  /** 数字或可转成数字的字符串。 */
  value: { type: [Number, String], default: 0 },
  /** 环比字符串（形如 +12.3%）；空字符串 = 不显示环比行。 */
  change: { type: String, default: '' },
  compareLabel: { type: String, default: '较昨日' },
  color: { type: String, default: '#409EFF' },
  /** 'number' | 'money' | 'percent' | 自定义函数。 */
  formatter: { type: [String, Function], default: 'number' },
  unit: { type: String, default: '' },
  hint: { type: String, default: '' }
})

const displayValue = ref(0)

const iconComponent = shallowRef(null)
if (typeof props.icon === 'string' && ElementPlusIconsVue[props.icon]) {
  iconComponent.value = markRaw(ElementPlusIconsVue[props.icon])
} else if (props.icon) {
  iconComponent.value = markRaw(props.icon)
}

const isUp = computed(() => props.change?.startsWith('+'))
const isDown = computed(() => props.change?.startsWith('-'))
const changeText = computed(() => props.change?.replace(/^[+-]/, '') || '')
const changeClass = computed(() => (isUp.value ? 'up' : isDown.value ? 'down' : ''))

const displayText = computed(() => {
  const v = displayValue.value
  if (typeof props.formatter === 'function') return props.formatter(v)
  if (props.formatter === 'money') return money(v)
  if (props.formatter === 'percent') return percent(v)
  return compactNumber(v)
})

function animateTo(target) {
  const numTarget = Number(target)
  if (!Number.isFinite(numTarget)) {
    displayValue.value = 0
    return
  }
  const duration = 1200
  const start = performance.now()
  const from = Number.isFinite(displayValue.value) ? displayValue.value : 0

  function frame(now) {
    const t = Math.min((now - start) / duration, 1)
    const ease = 1 - Math.pow(1 - t, 3)
    displayValue.value = from + (numTarget - from) * ease
    if (t < 1) requestAnimationFrame(frame)
    else displayValue.value = numTarget
  }
  requestAnimationFrame(frame)
}

watch(() => props.value, (nv) => animateTo(nv), { immediate: true })
</script>

<style scoped>
.stat-card {
  border-radius: 12px;
  padding: 18px 20px;
  transition: all 0.3s ease;
  box-shadow: 0 2px 12px rgba(0, 0, 0, 0.04);
  height: 100%;
}
.stat-card:hover {
  transform: translateY(-2px);
  box-shadow: 0 6px 24px rgba(0, 0, 0, 0.08);
}
.stat-card-top { display: flex; align-items: flex-start; gap: 14px; }
.stat-icon { flex-shrink: 0; margin-top: 2px; }
.stat-info { flex: 1; min-width: 0; }
.stat-label {
  display: flex;
  align-items: center;
  gap: 4px;
  font-size: 13px;
  color: #606266;
  margin-bottom: 6px;
  font-weight: 500;
}
.stat-hint { font-size: 13px; color: #C0C4CC; cursor: help; }
.stat-value {
  font-size: 26px;
  font-weight: 700;
  font-variant-numeric: tabular-nums;
  line-height: 1.2;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.stat-value-text { letter-spacing: -0.5px; }
.stat-unit { font-size: 13px; font-weight: 500; margin-left: 4px; opacity: 0.8; }
.stat-card-bottom {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px solid rgba(0, 0, 0, 0.04);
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
.stat-change.up { color: #67C23A; background: rgba(103, 194, 58, 0.1); }
.stat-change.down { color: #F56C6C; background: rgba(245, 108, 108, 0.1); }
.stat-compare { font-size: 12px; color: #909399; }
</style>
