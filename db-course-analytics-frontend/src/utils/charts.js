/**
 * ECharts 的公共样式与 series 构造器。
 *
 * 抽出来的原因很实际：7 个页面各写一遍坐标轴/提示框样式，最后一定会出现
 * "同一个平台上 5 种网格线颜色、3 种提示框字体"。这里定义一次，页面只提供数据。
 */

/** 分类色板。顺序固定 —— 换页面时同一个含义应该是同一个颜色。 */
export const PALETTE = ['#409EFF', '#67C23A', '#E6A23C', '#F56C6C', '#8E44AD', '#00BCD4', '#FF9800']

export const TOOLTIP = {
  trigger: 'axis',
  backgroundColor: 'rgba(255,255,255,0.96)',
  borderWidth: 0,
  borderColor: 'transparent',
  padding: [8, 12],
  textStyle: { fontSize: 12, color: '#303133' },
  extraCssText: 'box-shadow: 0 4px 16px rgba(0,0,0,0.10); border-radius: 6px;'
}

export const GRID = { left: 56, right: 24, top: 28, bottom: 44, containLabel: false }

export const CATEGORY_AXIS = {
  type: 'category',
  boundaryGap: false,
  axisLine: { lineStyle: { color: '#E4E7ED' } },
  axisLabel: { color: '#909399', fontSize: 11 },
  axisTick: { show: false }
}

export const VALUE_AXIS = {
  type: 'value',
  splitLine: { lineStyle: { color: '#F2F3F5', type: 'dashed' } },
  axisLabel: { color: '#909399', fontSize: 11 },
  axisLine: { show: false },
  axisTick: { show: false }
}

/** 大数字轴标签：轴上写 1234567 没人读得出量级。 */
export function compactAxisLabel(v) {
  const n = Number(v)
  if (!Number.isFinite(n)) return v
  const abs = Math.abs(n)
  if (abs >= 1e8) return (n / 1e8).toFixed(1) + '亿'
  if (abs >= 1e4) return (n / 1e4).toFixed(1) + '万'
  return String(n)
}

/** 折线 serie。area=true 时加渐变面积（只在最需要强调的那条上开）。 */
export function lineSeries(name, data, index = 0, { area = false, yAxisIndex = 0, smooth = true } = {}) {
  const color = PALETTE[index % PALETTE.length]
  const s = {
    name,
    type: 'line',
    smooth,
    symbol: 'none',
    yAxisIndex,
    lineStyle: { width: 2, color },
    itemStyle: { color },
    data
  }
  if (area) {
    s.areaStyle = {
      color: {
        type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
        colorStops: [
          { offset: 0, color: hexToRgba(color, 0.28) },
          { offset: 1, color: hexToRgba(color, 0.02) }
        ]
      }
    }
  }
  return s
}

/** 柱状 serie。 */
export function barSeries(name, data, index = 0, { yAxisIndex = 0, stack = null, horizontal = false } = {}) {
  const color = PALETTE[index % PALETTE.length]
  return {
    name,
    type: 'bar',
    yAxisIndex,
    stack: stack || undefined,
    barMaxWidth: horizontal ? 18 : 28,
    itemStyle: { color, borderRadius: horizontal ? [0, 4, 4, 0] : [4, 4, 0, 0] },
    data
  }
}

export function hexToRgba(hex, alpha) {
  const h = String(hex).replace('#', '')
  const full = h.length === 3 ? h.split('').map((c) => c + c).join('') : h
  const r = parseInt(full.slice(0, 2), 16)
  const g = parseInt(full.slice(2, 4), 16)
  const b = parseInt(full.slice(4, 6), 16)
  return `rgba(${r},${g},${b},${alpha})`
}

/** 空数据时给一个明确的提示，而不是一张只有网格线的空图。 */
export function emptyOption(text = '当前区间没有数据') {
  return {
    title: {
      text,
      left: 'center',
      top: 'middle',
      textStyle: { color: '#C0C4CC', fontSize: 13, fontWeight: 'normal' }
    },
    xAxis: { show: false },
    yAxis: { show: false },
    series: []
  }
}
