<template>
  <div class="chart-wrapper">
    <VChart :option="chartOption" autoresize class="chart-instance" />
  </div>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  data: { type: Array, default: () => [] },
  title: { type: String, default: '今日事件趋势(按小时)' },
  loading: { type: Boolean, default: false }
})

const colorPalette = ['#409EFF', '#67C23A', '#E6A23C', '#F56C6C']

const chartOption = computed(() => ({
  tooltip: {
    trigger: 'axis',
    backgroundColor: 'rgba(255,255,255,0.95)',
    borderWidth: 0,
    boxShadow: '0 4px 12px rgba(0,0,0,0.08)',
    textStyle: { fontSize: 12 }
  },
  legend: {
    data: ['页面浏览', '点击', '搜索', '下单'],
    bottom: 0,
    textStyle: { fontSize: 12, color: '#606266' },
    icon: 'circle',
    itemWidth: 8,
    itemHeight: 8
  },
  grid: {
    left: 50,
    right: 20,
    top: 20,
    bottom: 40
  },
  xAxis: {
    type: 'category',
    data: props.data.map(d => d.hour),
    boundaryGap: false,
    axisLine: { lineStyle: { color: '#E4E7ED' } },
    axisLabel: { color: '#909399', fontSize: 11 },
    axisTick: { show: false }
  },
  yAxis: {
    type: 'value',
    splitLine: { lineStyle: { color: '#F2F3F5', type: 'dashed' } },
    axisLabel: {
      color: '#909399',
      fontSize: 11,
      formatter: (v) => v >= 10000 ? (v / 10000).toFixed(0) + '万' : v
    }
  },
  series: [
    {
      name: '页面浏览',
      type: 'line',
      smooth: true,
      symbol: 'none',
      lineStyle: { width: 2, color: colorPalette[0] },
      areaStyle: {
        color: {
          type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [
            { offset: 0, color: 'rgba(64,158,255,0.3)' },
            { offset: 1, color: 'rgba(64,158,255,0.02)' }
          ]
        }
      },
      data: props.data.map(d => d.page_view)
    },
    {
      name: '点击',
      type: 'line',
      smooth: true,
      symbol: 'none',
      lineStyle: { width: 2, color: colorPalette[1] },
      areaStyle: {
        color: {
          type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [
            { offset: 0, color: 'rgba(103,194,58,0.25)' },
            { offset: 1, color: 'rgba(103,194,58,0.02)' }
          ]
        }
      },
      data: props.data.map(d => d.click)
    },
    {
      name: '搜索',
      type: 'line',
      smooth: true,
      symbol: 'none',
      lineStyle: { width: 2, color: colorPalette[2] },
      areaStyle: {
        color: {
          type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [
            { offset: 0, color: 'rgba(230,162,60,0.2)' },
            { offset: 1, color: 'rgba(230,162,60,0.02)' }
          ]
        }
      },
      data: props.data.map(d => d.search)
    },
    {
      name: '下单',
      type: 'line',
      smooth: true,
      symbol: 'none',
      lineStyle: { width: 2, color: colorPalette[3] },
      areaStyle: {
        color: {
          type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [
            { offset: 0, color: 'rgba(245,108,108,0.2)' },
            { offset: 1, color: 'rgba(245,108,108,0.02)' }
          ]
        }
      },
      data: props.data.map(d => d.order)
    }
  ]
}))
</script>

<style scoped>
.chart-wrapper {
  width: 100%;
  height: 100%;
  min-height: 300px;
}
.chart-instance {
  width: 100%;
  height: 100%;
}
</style>
