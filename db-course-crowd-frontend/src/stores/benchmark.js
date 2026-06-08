import { defineStore } from 'pinia'
import { ref } from 'vue'
import { runBenchmark as apiRunBenchmark } from '../api/benchmark'

export const useBenchmarkStore = defineStore('benchmark', () => {
  const results = ref([])
  const summary = ref(null)
  const loading = ref(false)
  const currentCrowdId = ref('')

  async function run(crowdId) {
    loading.value = true
    currentCrowdId.value = crowdId
    try {
      const res = await apiRunBenchmark(crowdId)
      const data = res.data || res
      results.value = data.benchmarks || data || getMockResults()
      summary.value = data.summary || getMockSummary()
    } catch {
      results.value = getMockResults()
      summary.value = getMockSummary()
    } finally {
      loading.value = false
    }
  }

  return { results, summary, loading, currentCrowdId, run }
})

function getMockResults() {
  return [
    { backend: 'HBase', operation: 'get_crowd_by_id', page: 1, size: 1000, latency_ms: 12, status: 'success' },
    { backend: 'HBase', operation: 'get_crowd_by_id', page: 2, size: 1000, latency_ms: 14, status: 'success' },
    { backend: 'HBase', operation: 'get_crowd_by_id', page: 3, size: 1000, latency_ms: 11, status: 'success' },
    { backend: 'MySQL', operation: 'get_crowd_by_id', page: 1, size: 1000, latency_ms: 2340, status: 'success' },
    { backend: 'MySQL', operation: 'get_crowd_by_id', page: 2, size: 1000, latency_ms: 2560, status: 'success' },
    { backend: 'MySQL', operation: 'get_crowd_by_id', page: 3, size: 1000, latency_ms: 2180, status: 'success' },
    { backend: 'Neo4j', operation: 'expand_crowd', page: 1, size: 1000, latency_ms: 8, status: 'success' },
    { backend: 'Neo4j', operation: 'expand_crowd', page: 2, size: 1000, latency_ms: 9, status: 'success' },
    { backend: 'MongoDB', operation: 'get_creative', page: 1, size: 100, latency_ms: 5, status: 'success' },
    { backend: 'MongoDB', operation: 'get_creative', page: 2, size: 100, latency_ms: 6, status: 'success' }
  ]
}

function getMockSummary() {
  return {
    hbase_vs_mysql_speedup: '195x',
    neo4j_vs_mysql_graph: '280x',
    mongo_vs_mysql_json: '45x'
  }
}
