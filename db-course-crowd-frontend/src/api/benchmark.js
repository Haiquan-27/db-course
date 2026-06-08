import request from './request'

export function runBenchmark(crowdId) {
  return request.get('/benchmark/crowd-query', { params: { crowd_id: crowdId } })
}

export function fetchBenchmarkHistory() {
  return request.get('/benchmark/history')
}
