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
      results.value = data.benchmarks || data || []
      summary.value = data.summary || null
    } catch (e) {
      console.error('Benchmark failed', e)
      results.value = []
      summary.value = null
      throw e
    } finally {
      loading.value = false
    }
  }

  return { results, summary, loading, currentCrowdId, run }
})
