<template>
  <el-tooltip v-if="tip" :content="tip" placement="top" :show-after="150">
    <el-icon class="help-icon"><QuestionFilled /></el-icon>
  </el-tooltip>
</template>

<script setup>
import { QuestionFilled } from '@element-plus/icons-vue'

/**
 * 一个光秃秃的 ? 图标。放口径说明用。
 *
 * 口径收进 ?，不铺在界面上：每次都在的长句，看第二遍就是噪音；
 * 而真正需要它的人会去点那一个问号。tip 为空就什么都不渲染。
 */
defineProps({
  /** 口径说明，一句话。 */
  tip: { type: String, default: '' }
})
</script>

<style scoped>
.help-icon { font-size: 13px; color: #C0C4CC; cursor: help; }
</style>
