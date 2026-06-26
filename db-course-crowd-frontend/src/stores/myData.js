import { defineStore } from 'pinia'
import { ref } from 'vue'
import {
  fetchMyStats as apiFetchStats,
  fetchMyTrend as apiFetchTrend,
  fetchByStore as apiFetchByStore
} from '../api/myData'
import { useStudentIdStore } from './studentId'

export const useMyDataStore = defineStore('myData', () => {
  const stats = ref(null)
  const trend = ref([])
  const byStore = ref(null)
  const loading = ref(false)
  const error = ref('')

  async function fetchStats() {
    try {
      const res = await apiFetchStats()
      stats.value = res.data || res
      error.value = ''
    } catch (e) {
      error.value = e.response?.data?.error || e.message || '获取统计失败'
    }
  }

  async function fetchTrend(days = 7) {
    try {
      const res = await apiFetchTrend(days)
      trend.value = res.data || res || []
    } catch (e) {
      trend.value = []
    }
  }

  async function fetchByStore() {
    try {
      const res = await apiFetchByStore()
      byStore.value = res.data || res
    } catch (e) {
      byStore.value = null
    }
  }

  async function fetchAll() {
    const sid = useStudentIdStore()
    if (!sid.hasId) {
      error.value = '请先在顶部输入你的 ID'
      stats.value = null
      trend.value = []
      byStore.value = null
      return
    }
    loading.value = true
    error.value = ''
    try {
      await Promise.all([fetchStats(), fetchTrend(7), fetchByStore()])
    } finally {
      loading.value = false
    }
  }

  return { stats, trend, byStore, loading, error, fetchStats, fetchTrend, fetchByStore, fetchAll }
})
