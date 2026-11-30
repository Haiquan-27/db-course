<template>
  <div class="chart-wrapper">
    <VChart :option="chartOption" autoresize class="chart-instance" />
  </div>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  data: { type: Array, default: () => [] },
  title: { type: String, default: 'Top 10 人群包' },
  // auto = 人 / 万 by magnitude, person = always raw count, wan = always 万
  unit: { type: String, default: 'auto' }
})

const colors = ['#5470C6', '#91CC75', '#FAC858', '#EE6666', '#73C0DE', '#3BA272', '#FC8452', '#9A60B4', '#EA7CCC', '#1A73E8']

// Crowd sizes in the demo are ~700 users. Showing everything as "0万" makes
// the chart look empty, so the default only switches to 万 when big enough.
function formatCount(v, unit) {
  const n = Number(v || 0)
  if (unit === 'person') return n.toLocaleString() + '人'
  if (unit === 'wan') return (n / 10000).toFixed(2) + '万'
  if (n >= 10000) return (n / 10000).toFixed(1) + '万'
  return n.toLocaleString()
}

const chartOption = computed(() => {
  // Read the unit here so the computed option is re-evaluated when it changes.
  // ECharts formatter callbacks run outside Vue's reactive tracking, so reading
  // props.unit only inside them would never trigger an update.
  const unit = props.unit
  const fmt = (v) => formatCount(v, unit)
  return ({
  tooltip: {
    trigger: 'axis',
    axisPointer: { type: 'shadow' },
    backgroundColor: 'rgba(255,255,255,0.95)',
    borderWidth: 0,
    textStyle: { fontSize: 12 },
    formatter: (params) => {
      const p = params[0]
      return `<strong>${p.name}</strong><br/>用户量: ${fmt(p.value)}`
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
      formatter: (v) => fmt(v)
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
      formatter: (p) => fmt(p.value)
    }
  }]
  })
})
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
