/**
 * 展示层的格式化。集中在一处，因为"同一个数字在两个页面上写成两种样子"
 * 是这类看板最常见的廉价错误（总览写 1.2万、榜单写 12345）。
 */

/** 大数字压缩：>= 1 亿读作"亿"，>= 1 万读作"万"。 */
export function compactNumber(v) {
  if (v === null || v === undefined || v === '') return '-'
  const n = Number(v)
  if (!Number.isFinite(n)) return '-'
  const abs = Math.abs(n)
  if (abs >= 1e8) return (n / 1e8).toFixed(2) + '亿'
  if (abs >= 1e4) return (n / 1e4).toFixed(2) + '万'
  return n.toLocaleString('zh-CN')
}

/** 千分位原样显示（表格里用，压缩过的数字对不上账）。 */
export function plainNumber(v, digits = 0) {
  if (v === null || v === undefined || v === '') return '-'
  const n = Number(v)
  if (!Number.isFinite(n)) return '-'
  return n.toLocaleString('zh-CN', { minimumFractionDigits: digits, maximumFractionDigits: digits })
}

/** 金额：两位小数 + ¥。 */
export function money(v) {
  if (v === null || v === undefined || v === '') return '-'
  const n = Number(v)
  if (!Number.isFinite(n)) return '-'
  return '¥' + n.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
}

/**
 * 比率 → 百分比。
 *
 * ADS 里的 *_rate 列存的都是 0~1 的小数（不是 0~100），所以这里乘 100。
 * 界面上出现过"转化率 0.32%"这种数量级错误的根源，就是某处多乘/少乘了一次 100。
 */
export function percent(v, digits = 2) {
  if (v === null || v === undefined || v === '') return '-'
  const n = Number(v)
  if (!Number.isFinite(n)) return '-'
  return (n * 100).toFixed(digits) + '%'
}

/** 同比/环比的带符号百分比：入参是两个原始值。 */
export function deltaPercent(current, previous) {
  const c = Number(current)
  const p = Number(previous)
  if (!Number.isFinite(c) || !Number.isFinite(p) || p === 0) return ''
  const d = ((c - p) / p) * 100
  return (d >= 0 ? '+' : '') + d.toFixed(1) + '%'
}

/** 榜单名次变化：正数表示名次上升（rank_delta = prev_rank - rank）。 */
export function rankDeltaText(delta) {
  if (delta === null || delta === undefined) return '新上榜'
  const d = Number(delta)
  if (!Number.isFinite(d) || d === 0) return '持平'
  return d > 0 ? `↑${d}` : `↓${Math.abs(d)}`
}

/**
 * 耗时：点查面板要把它显示出来，这是"慢路径 vs 快路径"这个教学点唯一的证据。
 */
export function duration(ms) {
  if (ms === null || ms === undefined) return '-'
  const n = Number(ms)
  if (!Number.isFinite(n)) return '-'
  return n >= 1000 ? (n / 1000).toFixed(2) + ' s' : n + ' ms'
}

/** 把 yyyy-MM-dd 转成"今天/昨天"这类更好认的标签（只用于轴标签，不动数据）。 */
export function shortDate(dt) {
  if (!dt) return ''
  return String(dt).slice(5)
}
