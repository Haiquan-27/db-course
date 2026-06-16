import request from './request'

export function runBenchmark(crowdId) {
  return request.get('/benchmark/crowd-query', { params: { crowd_id: crowdId } })
}

export function fetchBenchmarkHistory() {
  return request.get('/benchmark/history')
}

/**
 * Stress test a single backend N times. Returns latency stats
 * (p50/p95/p99/min/max/avg/stddev + histogram).
 *
 * @param {string} backend - X-Storage-Backend whitelist value
 *   (crowd-hbase, crowd-mysql, rec-hbase, rec-mysql,
 *    graph-neo4j, graph-mysql, ad-mongo, ad-mysql-json)
 * @param {{crowd_id?: string, user_id?: string, iterations: number}} payload
 * @returns {Promise} axios response
 */
export function stressBenchmark(backend, payload) {
  return request.post('/benchmark/stress', payload, {
    headers: { 'X-Storage-Backend': backend },
    timeout: 60000
  })
}
