import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { fetchCrowdList as apiFetchCrowdList, fetchCrowdDetail, exportCrowd, expandCrowd } from '../api/crowd'

export const useCrowdStore = defineStore('crowd', () => {
  const crowds = ref([])
  const current = ref(null)
  const loading = ref(false)
  const total = ref(0)

  const crowdOptions = computed(() =>
    crowds.value.map(c => ({ label: c.name, value: c.crowd_id }))
  )

  async function fetchList(params = {}) {
    loading.value = true
    try {
      const res = await apiFetchCrowdList(params)
      const data = res.data || res
      crowds.value = data.list || data || []
      total.value = data.total || crowds.value.length
    } catch (e) {
      console.error('Failed to fetch crowds', e)
      crowds.value = []
      total.value = 0
    } finally {
      loading.value = false
    }
  }

  async function fetchOne(crowdId) {
    loading.value = true
    try {
      const res = await fetchCrowdDetail(crowdId)
      current.value = res.data || res
    } finally {
      loading.value = false
    }
  }

  async function doExport(crowdId, format = 'csv') {
    const res = await exportCrowd({ crowd_id: crowdId, format })
    return res.data || res
  }

  async function doExpand(data) {
    const res = await expandCrowd(data)
    return res.data || res
  }

  return { crowds, current, loading, total, crowdOptions, fetchList, fetchOne, doExport, doExpand }
})
