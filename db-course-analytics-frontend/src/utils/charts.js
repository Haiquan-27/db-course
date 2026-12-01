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

/**
 * 大数字轴标签：轴上写 1234567 没人读得出量级。
 *
 * 保留两位小数再裁掉尾零，而不是固定一位：指标量级在百万级时，轴刻度常是
 * 1900000 / 1950000 / 2000000，一位小数会全部被四舍五入成 "190.0万"，轴上出现
 * 三个一模一样的标签 —— 看起来像刻度重复，实际是格式化精度不够。
 */
export function compactAxisLabel(v) {
  const n = Number(v)
  if (!Number.isFinite(n)) return v
  const abs = Math.abs(n)
  const scaled = (base, unit) => {
    const s = (n / base).toFixed(2).replace(/\.?0+$/, '')
    return s + unit
  }
  if (abs >= 1e8) return scaled(1e8, '亿')
  if (abs >= 1e4) return scaled(1e4, '万')
  return String(n)
}

/**
 * 折线图纵轴的"贴合数据"区间，不从 0 开始。
 *
 * 这是 `axisRange(values, 'fit')` 的实现。日趋势指标的量级很大（DAU 三十几万、
 * PV 一百九十万），如果轴从 0 起，一周内的波动会被压成贴着顶边的一条直线 ——
 * 看图的人只能读到"很大"，读不到"涨了还是跌了"。这里按数据自身区间上下各留 padding，
 * 让变化可见。
 *
 * 不要再把它当默认口径用：截断的轴会把 ±0.2% 的抖动画成满屏锯齿，读图的人会以为
 * 业务在剧烈震荡。默认给 `axisRange(..., 'zero')`，只在用户主动要"看细节"时用这个。
 *
 * 负数不出现（业务指标都是计数/金额），所以下限钳在 0；全 0 或只有单个值时
 * 给一个不塌陷的区间（ECharts 在 min===max 时会把轴画成一条线）。
 */
export function dataRange(values, padding = 0.08) {
  // null/undefined 要排除而不是交给 Number：Number(null) === 0，会把 0 混进
  // 真实值里，轴又被迫从 0 起 —— 恰好是这里要避免的事。
  const nums = values
    .filter((v) => v !== null && v !== undefined && v !== '')
    .map(Number)
    .filter((n) => Number.isFinite(n))
  if (!nums.length) return [0, 1]
  const min = Math.min(...nums)
  const max = Math.max(...nums)
  if (min === max) {
    const pad = Math.max(1, Math.abs(min) * 0.1)
    return [Math.max(0, min - pad), max + pad]
  }
  const span = max - min
  return [Math.max(0, min - span * padding), max + span * padding]
}

/**
 * 折线纵轴的取值策略 —— 给页面一个「从 0 起 / 按数据缩放」的开关用。
 *
 * 两种口径各有各的骗法，所以让读图的人自己选，而不是由代码替他决定：
 *
 * - `'zero'` 从 0 起：诚实。量级大、波动小的指标（DAU 36.12万~36.24万）会压成
 *   一条近乎平直的线 —— 那正是它真实的样子。
 * - `'fit'`  贴合数据区间：±0.2% 的抖动被拉满整个面板，看着像业务在剧烈震荡。
 *   细节看得清，但只在你知道轴被截断时才不会误读。
 *
 * 默认 `'zero'`：ECharts 的 value 轴本来（`scale:false`）一定包含 0，是显式给了
 * min/max 才截断的；把截断做成默认，等于默认输出一张夸大的图。
 *
 * 返回 `max: null` 是让 ECharts 自己挑好看的刻度上界（它对 `null` 的处理就是 auto），
 * 比手写一个 `max * 1.1` 更容易得到 40万 这种整数刻度。
 */
export function axisRange(values, scale = 'zero', padding = 0.08) {
  if (scale === 'fit') {
    const [min, max] = dataRange(values, padding)
    return { min, max }
  }
  return { min: 0, max: null }
}

/**
 * 折线 serie。area=true 时加渐变面积（只在最需要强调的那条上开）。
 *
 * connectNulls 默认关：缺口通常代表"那天确实没有数据"，连起来会假装有。
 * 但留存曲线是另一回事 —— 它只在 d0/d1/d3/d7… 这些采样日有值，中间的 null
 * 是"没采这个点"而不是"留存为 0"，不连起来就只剩 d0→d1 一小段。
 */
export function lineSeries(name, data, index = 0, { area = false, yAxisIndex = 0, smooth = true, connectNulls = false } = {}) {
  const color = PALETTE[index % PALETTE.length]
  const s = {
    name,
    type: 'line',
    smooth,
    symbol: 'none',
    yAxisIndex,
    connectNulls,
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
