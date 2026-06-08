<template>
  <div class="chart-wrapper">
    <VChart :option="chartOption" autoresize class="chart-instance" />
  </div>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  data: { type: Array, default: () => [] },
  title: { type: String, default: 'Top 10 人群包' }
})

const colors = ['#5470C6', '#91CC75', '#FAC858', '#EE6666', '#73C0DE', '#3BA272', '#FC8452', '#9A60B4', '#EA7CCC', '#1A73E8']

const chartOption = computed(() => ({
  tooltip: {
    trigger: 'axis',
    axisPointer: { type: 'shadow' },
    backgroundColor: 'rgba(255,255,255,0.95)',
    borderWidth: 0,
    textStyle: { fontSize: 12 },
    formatter: (params) => {
      const p = params[0]
      return `<strong>${p.name}</strong><br/>用户量: ${(p.value / 10000).toFixed(0)}万`
    }
  },
  grid: {
    left: 100,
    right: 40,
    top: 10,
    bottom: 20
  },
  xAxis: {
    type: 'value',
    axisLabel: {
      color: '#909399',
      fontSize: 11,
      formatter: (v) => (v / 10000).toFixed(0) + '万'
    },
    splitLine: { lineStyle: { color: '#F2F3F5', type: 'dashed' } }
  },
  yAxis: {
    type: 'category',
    data: props.data.map(d => d.name).reverse(),
    axisLine: { show: false },
    axisTick: { show: false },
    axisLabel: { color: '#303133', fontSize: 12, fontWeight: 500 }
  },
  series: [{
    type: 'bar',
    data: props.data.map((d, i) => ({
      value: d.count,
      itemStyle: {
        color: {
          type: 'linear', x: 0, y: 0, x2: 1, y2: 0,
          colorStops: [
            { offset: 0, color: colors[i % colors.length] },
            { offset: 1, color: colors[(i + 2) % colors.length] + '99' }
          ]
        },
        borderRadius: [0, 6, 6, 0]
      }
    })).reverse(),
    barWidth: 22,
    label: {
      show: true,
      position: 'right',
      color: '#606266',
      fontSize: 11,
      formatter: (p) => (p.value / 10000).toFixed(0) + '万'
    }
  }]
}))
</script>

<style scoped>
.chart-wrapper {
  width: 100%;
  height: 100%;
  min-height: 320px;
}
.chart-instance {
  width: 100%;
  height: 100%;
}
</style>
