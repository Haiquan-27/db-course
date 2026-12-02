<template>
  <span class="filter-label">
    {{ text }}
    <HelpIcon :tip="tip" />
  </span>
</template>

<script setup>
import HelpIcon from './HelpIcon.vue'

/**
 * 筛选项标签：文字 + 可选的 ? 口径说明。
 *
 * 口径收进 ?，不铺在筛选行上 —— 一行筛选后面跟三句解释，读的人第一眼看到的
 * 就不是控件了；而且那三句每次都在，看第二遍就是噪音。
 */
defineProps({
  text: { type: String, required: true },
  /** 口径说明，一句话。空则不显示 ?。 */
  tip: { type: String, default: '' }
})
</script>

<style scoped>
.filter-label {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 13px;
  color: #606266;
  font-weight: 500;
}
</style>
