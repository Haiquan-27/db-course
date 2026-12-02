<template>
  <el-card shadow="never" class="chart-panel" :body-style="{ padding: '16px 18px 8px' }">
    <template #header>
      <div class="panel-head">
        <div class="panel-title-wrap">
          <span class="panel-title">{{ title }}</span>
          <el-tooltip v-if="help" :content="help" placement="top">
            <el-icon class="panel-help"><QuestionFilled /></el-icon>
          </el-tooltip>
          <span v-if="subtitle" class="panel-subtitle">{{ subtitle }}</span>
        </div>
        <div class="panel-extra">
          <slot name="extra" />
        </div>
      </div>
    </template>

    <el-alert
      v-if="error"
      type="error"
      :closable="false"
      show-icon
      :title="error"
      class="panel-alert"
    />
    <el-alert
      v-else-if="note"
      type="info"
      :closable="false"
      show-icon
      :title="note"
      class="panel-alert"
    />

    <div v-loading="loading" :style="{ height: height + 'px' }">
      <VChart
        v-if="!error"
        :option="chartOption"
        :style="{ height: height + 'px', width: '100%' }"
        autoresize
        @click="onChartClick"
        @mouseover="onChartHover"
        @mouseout="onChartHover(null)"
      />
    </div>

    <div v-if="$slots.footer" class="panel-footer">
      <slot name="footer" />
    </div>
  </el-card>
</template>

<script setup>
import { computed } from 'vue'
import { QuestionFilled } from '@element-plus/icons-vue'
import { emptyOption } from '../utils/charts'

/**
 * 图表卡片：标题 + 加载态 + 错误/提示 + 图表，四处都在用的同一套外壳。
 *
 * error 与 note 分开：error 是"这次请求失败了"，note 是"请求成功了但状态要说一句"
 * （例如实时层还没起 —— 那不是故障）。混成一个就没法区分"链路断了"和"这一层没开"。
 *
 * help 是**口径**（"这个指标怎么算的"），一句话，收在标题旁的 ? 里。
 * 口径不铺在画布上：卡片上留长段说明，读的人第一眼看到的就不是数据了。
 * 展开的推导、取舍、为什么这么定 —— 那些属于 docs/，不属于看板。
 */
const props = defineProps({
  title: { type: String, required: true },
  subtitle: { type: String, default: '' },
  /** 口径说明，一句话，渲染成标题旁的 ?。 */
  help: { type: String, default: '' },
  option: { type: Object, default: null },
  loading: { type: Boolean, default: false },
  error: { type: String, default: '' },
  note: { type: String, default: '' },
  height: { type: Number, default: 320 },
  /** 数据为空时的占位文案。 */
  emptyText: { type: String, default: '当前区间没有数据' }
})

const chartOption = computed(() => props.option || emptyOption(props.emptyText))

/**
 * 图表交互事件原样抛给页面：click 用来做"点一下 → 联动/下钻"，
 * hover 用来做"指到这里 → 明细表里对应的那一行亮起来"。
 * VChart 把 ECharts 事件绑在组件上（onClick → click），这里只是改名转发，
 * 让页面不必知道底层是 vue-echarts。
 */
const emit = defineEmits(['chart-click', 'chart-hover'])

function onChartClick(params) {
  emit('chart-click', params)
}

function onChartHover(params) {
  emit('chart-hover', params)
}
</script>

<style scoped>
.chart-panel {
  border-radius: 10px;
  border: 1px solid #EBEEF5;
}
.panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  /* 侧栏面板（lg=8/10，1440 宽下只有 ~400px）里标题 + 副标题 + 控件放不下一行。
     换行让控件掉到第二行，而不是把副标题压成竖排或让开关溢出卡片。 */
  flex-wrap: wrap;
}
.panel-title-wrap {
  display: flex;
  align-items: baseline;
  gap: 10px;
  min-width: 0;
  /* 副标题比标题长得多，窄面板里让它自己换行，标题才不会被挤没。 */
  flex-wrap: wrap;
}
.panel-title {
  font-size: 15px;
  font-weight: 600;
  color: #303133;
}
.panel-subtitle {
  font-size: 12px;
  color: #909399;
}
.panel-help { font-size: 14px; color: #C0C4CC; cursor: help; align-self: center; }
.panel-extra {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
}
.panel-alert {
  margin-bottom: 8px;
}
.panel-footer {
  padding: 4px 0 8px;
}
</style>
