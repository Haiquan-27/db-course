<template>
  <div class="search-page">
    <div class="search-page-body">
      <el-row :gutter="24">
        <!-- 筛选侧边栏 -->
        <el-col :xs="24" :sm="6" class="filter-sidebar">
          <el-card>
            <template #header>
              <span>筛选条件</span>
              <el-button text size="small" @click="resetFilters">重置</el-button>
            </template>
            <div class="filter-section">
              <h4 class="filter-label">菜系</h4>
              <div class="filter-options">
                <el-tag
                  v-for="c in cuisineOptions"
                  :key="c"
                  :type="filters.cuisine === c ? 'warning' : 'info'"
                  :effect="filters.cuisine === c ? 'dark' : 'plain'"
                  class="filter-tag"
                  @click="filters.cuisine = filters.cuisine === c ? '' : c"
                >
                  {{ c }}
                </el-tag>
              </div>
            </div>
            <el-divider />
            <div class="filter-section">
              <h4 class="filter-label">人均价格</h4>
              <div class="filter-options">
                <el-tag
                  v-for="p in priceOptions"
                  :key="p.value"
                  :type="filters.priceLevel === p.value ? 'warning' : 'info'"
                  :effect="filters.priceLevel === p.value ? 'dark' : 'plain'"
                  class="filter-tag"
                  @click="filters.priceLevel = filters.priceLevel === p.value ? '' : p.value"
                >
                  {{ p.label }}
                </el-tag>
              </div>
            </div>
            <el-divider />
            <div class="filter-section">
              <h4 class="filter-label">区域</h4>
              <div class="filter-options">
                <el-tag
                  v-for="d in districtOptions"
                  :key="d"
                  :type="filters.district === d ? 'warning' : 'info'"
                  :effect="filters.district === d ? 'dark' : 'plain'"
                  class="filter-tag"
                  @click="filters.district = filters.district === d ? '' : d"
                >
                  {{ d }}
                </el-tag>
              </div>
            </div>
          </el-card>
        </el-col>

        <!-- 结果列表 -->
        <el-col :xs="24" :sm="18">
          <div class="result-header">
            <span class="result-count" v-if="total > 0">
              共找到 <strong>{{ total }}</strong> 家餐厅
            </span>
            <div class="result-sort">
              <el-radio-group v-model="sortBy" size="small" @change="loadResults">
                <el-radio-button value="rating">评分</el-radio-button>
                <el-radio-button value="sales">销量</el-radio-button>
                <el-radio-button value="distance">综合</el-radio-button>
              </el-radio-group>
            </div>
          </div>

          <div v-if="loading" class="search-loading">
            <el-skeleton :rows="5" animated />
          </div>

          <div v-else-if="results.length === 0" class="search-empty">
            <el-empty description="未找到相关餐厅" />
          </div>

          <el-row :gutter="16" v-else>
            <el-col
              v-for="r in results"
              :key="r.restaurant_id || r.id"
              :xs="24"
              :sm="12"
              :md="8"
              style="margin-bottom: 16px"
            >
              <RestaurantCard
                :restaurant="r"
                @click="goToRestaurant"
              />
            </el-col>
          </el-row>

          <div class="pagination-wrap" v-if="total > pageSize">
            <el-pagination
              v-model:current-page="currentPage"
              :page-size="pageSize"
              :total="total"
              layout="prev, pager, next"
              @current-change="loadResults"
            />
          </div>
        </el-col>
      </el-row>
    </div>
  </div>
</template>

<script setup>
import { ref, reactive, onMounted, watch, computed, inject } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getRestaurants } from '@/api/restaurant'
import { getCuisines, getDistricts } from '@/api/homepage'
import RestaurantCard from '@/components/RestaurantCard.vue'

const route = useRoute()
const router = useRouter()
const tracker = inject('$tracker')

const results = ref([])
const total = ref(0)
const currentPage = ref(1)
const pageSize = ref(20)
const loading = ref(false)
const sortBy = ref('rating')

const filters = reactive({
  cuisine: '',
  priceLevel: '',
  district: ''
})

const cuisineOptions = ref(['全部'])
const priceOptions = [
  { label: '经济实惠', value: 1 },
  { label: '平价美味', value: 2 },
  { label: '中等消费', value: 3 },
  { label: '品质餐饮', value: 4 },
  { label: '高端精致', value: 5 }
]
const districtOptions = ref(['全部'])

onMounted(async () => {
  if (route.query.kw) {
    filters.cuisine = ''
  }
  if (route.query.cuisine) {
    filters.cuisine = route.query.cuisine
  }
  loadFilterOptions()
  loadResults()
})

async function loadFilterOptions() {
  try {
    const [cuisineRes, districtRes] = await Promise.all([
      getCuisines().catch(() => ({ data: { code: -1 } })),
      getDistricts().catch(() => ({ data: { code: -1 } }))
    ])
    if (cuisineRes.data.code === 0 && cuisineRes.data.data?.length) {
      cuisineOptions.value = ['全部', ...cuisineRes.data.data.map(c => c.key || c)]
    }
    if (districtRes.data.code === 0 && districtRes.data.data?.length) {
      districtOptions.value = ['全部', ...districtRes.data.data]
    }
  } catch (e) {
    console.error('Failed to load filter options', e)
  }
}

watch(() => route.query, () => {
  currentPage.value = 1
  loadResults()
})

watch(() => ({ cuisine: filters.cuisine, priceLevel: filters.priceLevel, district: filters.district }), (newVal, oldVal) => {
  // Determine which filter changed by comparing old vs new values
  const filterType =
    newVal.cuisine !== oldVal.cuisine ? 'cuisine' :
    newVal.priceLevel !== oldVal.priceLevel ? 'price_level' :
    newVal.district !== oldVal.district ? 'district' : 'unknown'
  const filterValue =
    filterType === 'cuisine' ? newVal.cuisine :
    filterType === 'price_level' ? newVal.priceLevel :
    filterType === 'district' ? newVal.district : ''
  tracker?.track('filter_change', {
    extra_data: {
      filter_type: filterType,
      filter_value: filterValue,
      cuisine: newVal.cuisine,
      price_level: newVal.priceLevel,
      district: newVal.district
    }
  })
  currentPage.value = 1
  loadResults()
})

async function loadResults() {
  loading.value = true
  try {
    const params = {
      page: currentPage.value,
      size: pageSize.value,
      sort: sortBy.value,
      keyword: route.query.kw || '',
      cuisine: filters.cuisine === '全部' ? '' : filters.cuisine,
      priceMin: filters.priceLevel || undefined,
      priceMax: filters.priceLevel || undefined,
      district: filters.district === '全部' ? '' : filters.district
    }
    Object.keys(params).forEach(k => params[k] === undefined || params[k] === '' ? delete params[k] : '')
    const res = await getRestaurants(params)
    if (res.data.code === 0) {
      results.value = res.data.data?.list || []
      total.value = res.data.data?.total || 0
    }
  } catch (e) {
    console.error('Search failed', e)
  } finally {
    loading.value = false
  }
}

function resetFilters() {
  filters.cuisine = ''
  filters.priceLevel = ''
  filters.district = ''
}

function goToRestaurant(restaurant) {
  tracker?.track('click', {
    restaurant_id: restaurant.restaurant_id || restaurant.id,
    element_id: 'search_result_card'
  })
  router.push(`/restaurant/${restaurant.restaurant_id || restaurant.id}`)
}
</script>

<style scoped>
.search-page {
  background: #f5f7fa;
  min-height: 100vh;
}

.search-page-body {
  max-width: 1200px;
  margin: 0 auto;
  padding: 24px 20px;
}

.filter-sidebar {
  margin-bottom: 20px;
}

.filter-section {
  margin-bottom: 8px;
}

.filter-label {
  margin: 0 0 8px;
  font-size: 14px;
  color: #2c3e50;
}

.filter-options {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.filter-tag {
  cursor: pointer;
}

.result-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 16px;
  padding: 12px 16px;
  background: #fff;
  border-radius: 8px;
}

.result-count {
  font-size: 14px;
  color: #7f8c8d;
}

.result-count strong {
  color: #e67e22;
}

.search-loading {
  padding: 40px;
}

.search-empty {
  padding: 60px 0;
  min-height: 300px;
  display: flex;
  align-items: flex-start;
  justify-content: center;
}

.pagination-wrap {
  display: flex;
  justify-content: center;
  padding: 24px 0;
}
</style>
