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
    } catch {
      campaigns.value = getMockCampaigns()
      total.value = campaigns.value.length
    } finally {
      loading.value = false
    }
  }

  async function create(data) {
    try {
      const res = await apiCreateCampaign(data)
      return res.data || res
    } catch {
      return { campaign_id: 'mock_' + Date.now() }
    }
  }

  async function updateStatus(id, status) {
    try {
      await updateCampaignStatus(id, status)
    } catch {
      // ignore
    }
  }

  async function fetchAdvertisers() {
    try {
      const res = await fetchAdvertiserList()
      const data = res.data || res
      advertisers.value = data || []
    } catch {
      advertisers.value = getMockAdvertisers()
    }
  }

  return { campaigns, advertisers, current, loading, total, fetchList, create, updateStatus, fetchAdvertisers }
})

function getMockCampaigns() {
  return [
    { campaign_id: 'camp_001', advertiser_id: 'adv_001', advertiser_name: '海底捞', title: '火锅季满200减50', crowd_id: 'crowd_dinner_spicy_20260605_a3f2', crowd_name: '晚餐辣味偏好人群', budget: 500000, status: 1, ctr: 3.24, spend: 95000, impressions: 1250000, clicks: 38000, start_time: '2026-06-01T00:00:00Z', end_time: '2026-06-30T23:59:59Z', content_type: 'image' },
    { campaign_id: 'camp_002', advertiser_id: 'adv_002', advertiser_name: '西贝莜面村', title: '家庭套餐8折优惠', crowd_id: 'crowd_family_20260605_c4d2', crowd_name: '家庭聚餐人群', budget: 300000, status: 1, ctr: 2.86, spend: 42000, impressions: 800000, clicks: 22000, start_time: '2026-06-01T00:00:00Z', end_time: '2026-06-25T23:59:59Z', content_type: 'image' },
    { campaign_id: 'camp_003', advertiser_id: 'adv_003', advertiser_name: '太二酸菜鱼', title: '新品酸菜鱼免费升级', crowd_id: 'crowd_latenight_20260605_b7e1', crowd_name: '夜宵活跃用户', budget: 200000, status: 1, ctr: 4.12, spend: 38000, impressions: 520000, clicks: 18000, start_time: '2026-06-05T00:00:00Z', end_time: '2026-07-05T23:59:59Z', content_type: 'video' },
    { campaign_id: 'camp_004', advertiser_id: 'adv_004', advertiser_name: '星巴克', title: '夏日冰饮第二杯半价', crowd_id: 'crowd_sweet_20260605_f6g4', crowd_name: '甜品偏好人群', budget: 400000, status: 0, ctr: 2.55, spend: 12000, impressions: 350000, clicks: 8900, start_time: '2026-06-10T00:00:00Z', end_time: '2026-07-10T23:59:59Z', content_type: 'image' },
    { campaign_id: 'camp_005', advertiser_id: 'adv_005', advertiser_name: '肯德基', title: '早餐咖啡+汉堡套餐', crowd_id: 'crowd_breakfast_20260605_h7i5', crowd_name: '早餐通勤族', budget: 250000, status: 1, ctr: 3.78, spend: 65000, impressions: 950000, clicks: 36000, start_time: '2026-05-20T00:00:00Z', end_time: '2026-06-20T23:59:59Z', content_type: 'text' },
    { campaign_id: 'camp_006', advertiser_id: 'adv_006', advertiser_name: '瑞幸咖啡', title: '下午茶限时特惠', crowd_id: 'crowd_afternoon_tea_20260605_j8k6', crowd_name: '下午茶人群', budget: 180000, status: 1, ctr: 3.01, spend: 28000, impressions: 620000, clicks: 18700, start_time: '2026-06-01T00:00:00Z', end_time: '2026-06-28T23:59:59Z', content_type: 'image' },
    { campaign_id: 'camp_007', advertiser_id: 'adv_001', advertiser_name: '海底捞', title: '深夜火锅自习室', crowd_id: 'crowd_hotpot_fan_20260605_l9m7', crowd_name: '火锅深度爱好者', budget: 350000, status: 0, ctr: 1.85, spend: 8500, impressions: 280000, clicks: 5200, start_time: '2026-06-15T00:00:00Z', end_time: '2026-07-15T23:59:59Z', content_type: 'video' }
  ]
}

function getMockAdvertisers() {
  return [
    { advertiser_id: 'adv_001', name: '海底捞', brand: '海底捞' },
    { advertiser_id: 'adv_002', name: '西贝莜面村', brand: '西贝' },
    { advertiser_id: 'adv_003', name: '太二酸菜鱼', brand: '太二' },
    { advertiser_id: 'adv_004', name: '星巴克', brand: '星巴克' },
    { advertiser_id: 'adv_005', name: '肯德基', brand: '肯德基' },
    { advertiser_id: 'adv_006', name: '瑞幸咖啡', brand: '瑞幸' },
    { advertiser_id: 'adv_007', name: '必胜客', brand: '必胜客' },
    { advertiser_id: 'adv_008', name: '麦当劳', brand: '麦当劳' }
  ]
}
