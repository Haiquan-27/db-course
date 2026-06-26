import request from './request'

// 我的数据量看板 — 后端 data-volume-api（独立服务，nginx /api/my-data/ 路由）
// 学生 ID 由请求拦截器从 studentId store 注入 X-Student-Id header

export function fetchMyStats() {
  return request.get('/my-data/stats')
}

export function fetchMyTrend(days = 7) {
  return request.get('/my-data/trend', { params: { days } })
}

export function fetchByStore() {
  return request.get('/my-data/by-store')
}
