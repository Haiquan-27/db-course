import request from './request'

/**
 * 分析平台的接口。全部落在 /api/analytics 下（见后端 AnalyticsController 的映射）。
 *
 * request.js 的 baseURL 已经是 /api，所以这里的路径都以 /analytics 开头。
 * 响应体统一是 ApiResponse{code,message,data}，拦截器已经把 code!=0 变成 reject，
 * 所以调用方拿到的是整个信封，取数用 res.data。
 */

// ===================== 总览 =====================

/** 日粒度的平台指标趋势（一天一行）。 */
export const getOverview = (params) => request.get('/analytics/overview', { params })
/**
 * 首页：最新一天（T+1）+ 实时层当前状态。
 *
 * 这两个实时接口由页面每 30 秒轮询，轮询时传 `{ silent: true }`：失败不弹全局
 * toast（页面上的行内错误框已经在说同一件事，30 秒一条 toast 会叠满屏幕）。
 * 见 request.js 的 isSilent。
 */
export const getOverviewHome = (config) => request.get('/analytics/overview/home', config)
/** 分钟级在线设备数（Flink 分钟窗口精确去重）。刻意不缓存，每次都是新的。 */
export const getOnlineDevices = (config) => request.get('/analytics/overview/online', config)

// ===================== 事件分析 =====================

export const getEventDaily = (params) => request.get('/analytics/events/daily', { params })
export const getEventNames = (params) => request.get('/analytics/events/names', { params })

// ===================== 漏斗分析 =====================

/** window = 归因窗口天数（1..365）。 */
export const getFunnel = (params) => request.get('/analytics/funnel', { params })
export const getFunnelWindows = () => request.get('/analytics/funnel/windows')

// ===================== 分布分析 =====================

export const getDistribution = (params) => request.get('/analytics/distribution', { params })
export const getDimensions = (params) => request.get('/analytics/distribution/dimensions', { params })
export const getDistributionWindows = () => request.get('/analytics/distribution/windows')

// ===================== 排行榜 =====================

/** period = day/week/month；dt 不传取最新一期（响应里会回显实际用的期次）。 */
export const getLeaderboard = (params) => request.get('/analytics/leaderboard', { params })
export const getBoards = () => request.get('/analytics/leaderboard/boards')

// ===================== 留存分析 =====================

export const getRetentionCohort = (params) => request.get('/analytics/retention/cohort', { params })
export const getRetentionDays = () => request.get('/analytics/retention/days')

/**
 * 单用户点查 —— 走 Spark Thrift Server 现算，没有预聚合。
 *
 * 单独覆盖 timeout：全局是 30s，而这条路径首次查询要等 Spark 建会话，
 * 30s 会在"查询本来能成功"的时候先报超时 —— 那就把一个正常的慢变成了故障。
 */
export const getUserOverview = (userId, params) =>
  request.get(`/analytics/retention/user/${encodeURIComponent(userId)}`, {
    params,
    timeout: 180000
  })

/**
 * 只读 SQL 控制台。请求体就是裸 SQL 文本（不是 JSON 信封）——
 * 所以这里显式覆盖 Content-Type；写成 JSON 的话后端会拿到带引号的字符串。
 *
 * 路径是 `/retention/query` 而不是 `/query`：这个入口由 RetentionController 提供
 * （控制器类级映射是 /api/analytics/retention），ingress 与 nginx 都不做 rewrite，
 * 写成 /analytics/query 会稳定 404。
 */
export const runSql = (sql) =>
  request.post('/analytics/retention/query', sql, {
    headers: { 'Content-Type': 'text/plain' },
    timeout: 180000
  })

// ===================== 点击热力 =====================

export const getHeatmap = (params) => request.get('/analytics/heatmap', { params })
export const getPlacements = (params) => request.get('/analytics/heatmap/placements', { params })

// ===================== 元数据 =====================

/** 一次性拿到所有选择器的候选项 + Spark/缓存可用性。 */
export const getMeta = (params) => request.get('/analytics/meta', { params })
