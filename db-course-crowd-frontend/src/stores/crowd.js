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
    } catch {
      crowds.value = getMockCrowds()
      total.value = crowds.value.length
    } finally {
      loading.value = false
    }
  }

  async function fetchOne(crowdId) {
    loading.value = true
    try {
      const res = await fetchCrowdDetail(crowdId)
      current.value = res.data || res
    } catch {
      current.value = crowds.value.find(c => c.crowd_id === crowdId) || null
    } finally {
      loading.value = false
    }
  }

  async function doExport(crowdId, format = 'csv') {
    try {
      const res = await exportCrowd({ crowd_id: crowdId, format })
      return res.data || res
    } catch {
      return { download_url: '', user_count: 0 }
    }
  }

  async function doExpand(data) {
    try {
      const res = await expandCrowd(data)
      return res.data || res
    } catch {
      return { expanded_crowd_id: '', expanded_user_count: 0, expansion_ratio: 0 }
    }
  }

  return { crowds, current, loading, total, crowdOptions, fetchList, fetchOne, doExport, doExpand }
})

function getMockCrowds() {
  return [
    { crowd_id: 'crowd_dinner_spicy_20260605_a3f2', name: '晚餐辣味偏好人群', description: '晚餐时段偏好辣味菜系的活跃用户', user_count: 3800000, dimensions: { meal_time: 'dinner', taste: 'spicy' }, gen_time: '2026-06-05T02:00:00Z', storage_type: 'hbase', tags: ['晚餐', '辣味', '火锅'] },
    { crowd_id: 'crowd_latenight_20260605_b7e1', name: '夜宵活跃用户', description: '夜间21点至凌晨2点活跃下单的用户', user_count: 2900000, dimensions: { meal_time: 'latenight' }, gen_time: '2026-06-05T02:00:00Z', storage_type: 'hbase', tags: ['夜宵', '活跃'] },
    { crowd_id: 'crowd_family_20260605_c4d2', name: '家庭聚餐人群', description: '家庭场景就餐偏好用户', user_count: 2500000, dimensions: { scene: 'family' }, gen_time: '2026-06-05T02:00:00Z', storage_type: 'hbase', tags: ['家庭', '聚餐'] },
    { crowd_id: 'crowd_business_20260605_d5e3', name: '商务宴请人群', description: '商务场景高客单价用户', user_count: 2100000, dimensions: { scene: 'business', price_level: 4 }, gen_time: '2026-06-05T02:00:00Z', storage_type: 'hbase', tags: ['商务', '高消费'] },
    { crowd_id: 'crowd_sweet_20260605_f6g4', name: '甜品偏好人群', description: '高频下单甜品/饮品的用户', user_count: 1800000, dimensions: { taste: 'sweet' }, gen_time: '2026-06-04T02:00:00Z', storage_type: 'hbase', tags: ['甜品', '饮品'] },
    { crowd_id: 'crowd_breakfast_20260605_h7i5', name: '早餐通勤族', description: '早餐时段高频下单的上班族', user_count: 1650000, dimensions: { meal_time: 'breakfast' }, gen_time: '2026-06-04T02:00:00Z', storage_type: 'mysql', tags: ['早餐', '通勤'] },
    { crowd_id: 'crowd_afternoon_tea_20260605_j8k6', name: '下午茶人群', description: '下午茶时段活跃用户', user_count: 1420000, dimensions: { meal_time: 'afternoon' }, gen_time: '2026-06-04T02:00:00Z', storage_type: 'hbase', tags: ['下午茶', '休闲'] },
    { crowd_id: 'crowd_hotpot_fan_20260605_l9m7', name: '火锅深度爱好者', description: '月下单火锅>=5次的忠实顾客', user_count: 1280000, dimensions: { cuisine: 'hotpot', order_freq: 'high' }, gen_time: '2026-06-03T02:00:00Z', storage_type: 'hbase', tags: ['火锅', '高频'] },
    { crowd_id: 'crowd_japanese_20260605_n0o8', name: '日料尝鲜人群', description: '近期搜索/浏览日料的用户', user_count: 980000, dimensions: { cuisine: 'japanese' }, gen_time: '2026-06-03T02:00:00Z', storage_type: 'hbase', tags: ['日料', '尝鲜'] },
    { crowd_id: 'crowd_fitness_20260605_p1q9', name: '健身轻食人群', description: '轻食/沙拉高频消费者', user_count: 720000, dimensions: { cuisine: 'light', scene: 'solo' }, gen_time: '2026-06-03T02:00:00Z', storage_type: 'mysql', tags: ['健身', '轻食'] }
  ]
}
