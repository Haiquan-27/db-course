import { defineStore } from 'pinia'
import { ref } from 'vue'
import {
  fetchDashboardStats as apiFetchStats,
  fetchEventTrend as apiFetchEventTrend,
  fetchTopCrowds as apiFetchTopCrowds
} from '../api/dashboard'

export const useDashboardStore = defineStore('dashboard', () => {
  const stats = ref(null)
  const eventTrend = ref([])
  const topCrowds = ref([])
  const loading = ref(false)

  async function fetchStats() {
    try {
      const res = await apiFetchStats()
      stats.value = res.data || res
    } catch (e) {
      console.error('Failed to fetch dashboard stats', e)
    }
  }

  async function fetchEventTrend() {
    try {
      const res = await apiFetchEventTrend()
      eventTrend.value = res.data || res || []
    } catch (e) {
      console.error('Failed to fetch event trend', e)
      eventTrend.value = []
    }
  }

  async function fetchTopCrowds() {
    try {
      const res = await apiFetchTopCrowds()
      topCrowds.value = res.data || res || []
    } catch (e) {
      console.error('Failed to fetch top crowds', e)
      topCrowds.value = []
    }
  }

  async function fetchAll() {
    loading.value = true
    try {
      await Promise.all([
        fetchStats(),
        fetchEventTrend(),
        fetchTopCrowds()
      ])
    } finally {
      loading.value = false
    }
  }

  return {
    stats,
    eventTrend,
    topCrowds,
    loading,
    fetchStats,
    fetchEventTrend,
    fetchTopCrowds,
    fetchAll
  }
})
