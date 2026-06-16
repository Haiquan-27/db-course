import { defineStore } from 'pinia'
import { ref } from 'vue'
import { fetchCampaignList as apiFetchCampaigns, createCampaign as apiCreateCampaign, updateCampaignStatus, fetchAdvertiserList } from '../api/ad'

export const useCampaignStore = defineStore('campaign', () => {
  const campaigns = ref([])
  const advertisers = ref([])
  const current = ref(null)
  const loading = ref(false)
  const total = ref(0)

  async function fetchList(params = {}) {
    loading.value = true
    try {
      const res = await apiFetchCampaigns(params)
      const data = res.data || res
      campaigns.value = data.list || data || []
      total.value = data.total || campaigns.value.length
    } catch (e) {
      console.error('Failed to fetch campaigns', e)
      campaigns.value = []
      total.value = 0
    } finally {
      loading.value = false
    }
  }

  async function create(data) {
    const res = await apiCreateCampaign(data)
    return res.data || res
  }

  async function updateStatus(id, status) {
    await updateCampaignStatus(id, status)
  }

  async function fetchAdvertisers() {
    try {
      const res = await fetchAdvertiserList()
      const data = res.data || res
      advertisers.value = data || []
    } catch (e) {
      console.error('Failed to fetch advertisers', e)
      advertisers.value = []
    }
  }

  return { campaigns, advertisers, current, loading, total, fetchList, create, updateStatus, fetchAdvertisers }
})
