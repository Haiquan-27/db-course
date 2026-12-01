<template>
  <el-radio-group
    :model-value="modelValue"
    size="small"
    @update:model-value="$emit('update:modelValue', $event)"
  >
    <el-radio-button label="zero">从 0 起</el-radio-button>
    <el-radio-button label="fit">按数据缩放</el-radio-button>
  </el-radio-group>
</template>

<script setup>
/**
 * 纵轴口径开关：`'zero'` 从 0 起 / `'fit'` 贴合数据区间。
 *
 * 为什么做成控件而不是替用户选一个：两种画法各有各的骗法，而且没有"对的那个" ——
 * DAU 在 36.12万~36.24万 之间，从 0 起是一条平线（真实，但读不出变化），
 * 贴合数据是一条锯齿（变化清楚，但 0.2% 的抖动看着像崩盘）。控件把判断还给人，
 * 页面只负责把当前口径写清楚（默认见 `axisRange` 的注释）。
 */
defineProps({
  modelValue: { type: String, default: 'zero' }
})

defineEmits(['update:modelValue'])
</script>
