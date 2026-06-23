import request from './request'

export function fetchDashboardStats() {
  return request.get('/dashboard/stats')
}

export function fetchEventTrend() {
  return request.get('/dashboard/event-trend')
}

export function fetchTopCrowds() {
  return request.get('/dashboard/top-crowds')
}

export function fetchStorageBenchmark() {
  return request.get('/dashboard/storage-benchmark')
}
