<template>
  <div class="home-page">
    <!-- Hero 横幅 -->
    <div class="hero-section">
      <div class="hero-content">
        <h1 class="hero-title">美食点餐，尽享美味</h1>
        <p class="hero-subtitle">发现附近餐厅，一键下单，美味速达</p>
        <div class="hero-search">
          <el-input
            v-model="searchKeyword"
            placeholder="搜索餐厅、菜系或美食"
            size="large"
            clearable
            class="hero-search-input"
            @keyup.enter="handleSearch"
          >
            <template #prefix>
              <el-icon><Search /></el-icon>
            </template>
            <template #append>
              <el-button type="warning" @click="handleSearch">搜索</el-button>
            </template>
          </el-input>
        </div>
        <div class="hero-hot-keywords">
          <span class="hot-label">热门搜索：</span>
          <span
            v-for="kw in hotKeywords"
            :key="kw"
            class="hot-keyword"
            @click="clickHotKeyword(kw)"
          >
            {{ kw }}
          </span>
        </div>
      </div>
    </div>

    <div class="home-body">
      <!-- 广告Banner -->
      <AdBanner v-if="adData" :ad-data="adData" />

      <!-- 菜系导航 -->
      <section class="section">
        <h2 class="section-title">菜系分类</h2>
        <CuisineNav :cuisines="cuisineList" :active="activeCuisine" @select="handleCuisineSelect" />
      </section>

      <!-- 推荐餐厅 -->
      <section class="section">
        <div class="section-header">
          <h2 class="section-title">推荐餐厅</h2>
          <el-button text type="primary" @click="$router.push('/search')">查看更多</el-button>
        </div>
        <el-row :gutter="20">
          <el-col
            v-for="r in recommendedRestaurants"
            :key="r.restaurant_id || r.id"
            :xs="24"
            :sm="8"
            :md="6"
            :lg="6"
            style="margin-bottom: 20px"
          >
            <RestaurantCard
              :restaurant="r"
              @click="goToRestaurant"
            />
          </el-col>
        </el-row>
        <div v-if="!loading && recommendedRestaurants.length === 0" class="empty-state">
          <el-empty description="暂无推荐餐厅" />
        </div>
        <div v-if="loading" class="loading-state">
          <el-skeleton :rows="3" animated />
        </div>
      </section>

      <!-- 热门菜品 -->
      <section class="section">
        <h2 class="section-title">热门菜品</h2>
        <div class="hot-dishes-scroll">
          <div class="hot-dishes-track" v-if="hotDishes.length">
            <div
              v-for="dish in hotDishes"
              :key="dish.dish_id || dish.id"
              class="hot-dish-item"
              @click="handleHotDishClick(dish)"
            >
              <el-image
                :src="dish.image_url || '/img/dish/default.svg'"
                fit="cover"
                class="hot-dish-img"
              >
                <template #error>
                  <div class="hot-dish-placeholder">&#127858;</div>
                </template>
              </el-image>
              <div class="hot-dish-name">{{ dish.name }}</div>
              <div class="hot-dish-price">¥{{ dish.price }}</div>
            </div>
          </div>
          <div v-else-if="loadError" class="empty-state">
            <el-empty description="加载失败，请稍后重试">
              <el-button type="primary" @click="loadData">重新加载</el-button>
            </el-empty>
          </div>
          <div v-else-if="hotDishesError" class="empty-state">
            <el-empty description="热门菜品数据暂不可用" />
          </div>
          <div v-else-if="!loading" class="empty-state">
            <el-empty description="暂无热门菜品" />
          </div>
        </div>
        <div v-if="loading" class="loading-state">
          <el-skeleton :rows="2" animated />
        </div>
      </section>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, inject } from 'vue'
import { useRouter } from 'vue-router'
import { Search } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import { getRecommendations } from '@/api/restaurant'
import { getHotMenuItems } from '@/api/menu'
import { getHomepageAds, getHotKeywords, getCuisines } from '@/api/homepage'
import { useUserStore } from '@/stores/user'
import RestaurantCard from '@/components/RestaurantCard.vue'
import CuisineNav from '@/components/CuisineNav.vue'
import AdBanner from '@/components/AdBanner.vue'

const router = useRouter()
const tracker = inject('$tracker')
const userStore = useUserStore()

const searchKeyword = ref('')
const activeCuisine = ref('')
const recommendedRestaurants = ref([])
const hotDishes = ref([])
const loading = ref(true)
const hotDishesError = ref(false)
const loadError = ref(false)

const hotKeywords = ref([])
const cuisineList = ref([])
const adData = ref(null)

onMounted(async () => {
  await loadData()
})

async function loadData() {
  loading.value = true
  loadError.value = false
  try {
    const params = { city: userStore.city || '', meal_time: '', limit: 12 }
    if (userStore.userId) {
      params.user_id = userStore.userId
    }
    const [restRes, dishRes, adsRes, kwRes, cuisineRes] = await Promise.all([
      getRecommendations(params),
      getHotMenuItems({ city: '', limit: 20 }),
      getHomepageAds({ limit: 5 }).catch(() => ({ data: { code: -1 } })),
      getHotKeywords({ limit: 10 }).catch(() => ({ data: { code: -1 } })),
      getCuisines().catch(() => ({ data: { code: -1 } }))
    ])
    if (restRes.data.code === 0) {
      recommendedRestaurants.value = restRes.data.data || []
    }
    if (dishRes.data.code === 0) {
      hotDishes.value = dishRes.data.data || []
    }
    if (adsRes.data.code === 0) {
      const ads = adsRes.data.data || []
      if (ads.length > 0) {
        adData.value = ads[0]
      }
    }
    if (kwRes.data.code === 0) {
      hotKeywords.value = kwRes.data.data || []
    }
    if (cuisineRes.data.code === 0) {
      cuisineList.value = cuisineRes.data.data || []
    }
  } catch (e) {
    console.error('Failed to load homepage data', e)
    loadError.value = true
    if (e?.response?.status === 404) {
      hotDishesError.value = true
      ElMessage.warning('热门菜品数据暂不可用')
    } else {
      ElMessage.error('加载首页数据失败，请稍后重试')
    }
  } finally {
    loading.value = false
  }
}

function handleSearch() {
  if (!searchKeyword.value.trim()) return
  tracker?.track('search', {
    element_id: 'home_search',
    extra_data: { keyword: searchKeyword.value }
  })
  router.push({ path: '/search', query: { kw: searchKeyword.value } })
}

function clickHotKeyword(kw) {
  searchKeyword.value = kw
  tracker?.track('search', {
    element_id: 'hot_keyword',
    extra_data: { keyword: kw }
  })
  router.push({ path: '/search', query: { cuisine: kw } })
}

function handleCuisineSelect(cuisine) {
  activeCuisine.value = cuisine
  tracker?.track('click', {
    element_id: 'cuisine_nav',
    extra_data: { cuisine }
  })
  router.push({ path: '/search', query: cuisine ? { cuisine } : {} })
}

function goToRestaurant(restaurant) {
  tracker?.track('click', {
    restaurant_id: restaurant.restaurant_id || restaurant.id,
    element_id: 'recommend_card',
    extra_data: { name: restaurant.name }
  })
  router.push(`/restaurant/${restaurant.restaurant_id || restaurant.id}`)
}

function handleHotDishClick(dish) {
  tracker?.track('click', {
    element_id: 'hot_dish',
    extra_data: { name: dish.name, dish_id: dish.dish_id || dish.id }
  })
  const restaurantId = dish.restaurant_id || dish.restaurantId
  if (restaurantId) {
    router.push(`/restaurant/${restaurantId}`)
  } else {
    ElMessage.info('暂无餐厅详情')
  }
}
</script>

<style scoped>
.home-page {
  min-height: 100vh;
}

.hero-section {
  background: linear-gradient(135deg, #e67e22 0%, #f39c12 50%, #e67e22 100%);
  padding: 60px 20px;
  text-align: center;
  color: #fff;
}

.hero-content {
  max-width: 700px;
  margin: 0 auto;
}

.hero-title {
  font-size: 38px;
  margin: 0 0 12px;
  font-weight: 700;
}

.hero-subtitle {
  font-size: 18px;
  margin: 0 0 30px;
  opacity: 0.9;
}

.hero-search-input {
  max-width: 560px;
  margin: 0 auto;
}

.hero-search-input :deep(.el-input__wrapper) {
  border-radius: 24px 0 0 24px;
  background: #fff;
}

.hero-search-input :deep(.el-input-group__append) {
  border-radius: 0 24px 24px 0;
}

.hero-hot-keywords {
  margin-top: 16px;
  font-size: 13px;
  display: flex;
  justify-content: center;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}

.hot-label {
  opacity: 0.8;
}

.hot-keyword {
  cursor: pointer;
  padding: 2px 10px;
  background: rgba(255, 255, 255, 0.2);
  border-radius: 12px;
  transition: background 0.2s;
}

.hot-keyword:hover {
  background: rgba(255, 255, 255, 0.35);
}

.home-body {
  max-width: 1200px;
  margin: 0 auto;
  padding: 24px 20px;
}

.section {
  margin-bottom: 32px;
}

.section-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 16px;
}

.section-title {
  font-size: 20px;
  font-weight: 600;
  margin: 0 0 16px;
  color: #2c3e50;
  position: relative;
  padding-left: 12px;
}

.section-title::before {
  content: '';
  position: absolute;
  left: 0;
  top: 4px;
  bottom: 4px;
  width: 4px;
  background: #e67e22;
  border-radius: 2px;
}

.section-header .section-title {
  margin-bottom: 0;
}

.hot-dishes-scroll {
  overflow-x: auto;
  padding-bottom: 8px;
}

.hot-dishes-track {
  display: flex;
  gap: 14px;
}

.hot-dish-item {
  flex-shrink: 0;
  width: 140px;
  cursor: pointer;
  background: #fff;
  border-radius: 10px;
  padding: 10px;
  text-align: center;
  transition: transform 0.2s;
  border: 1px solid #eee;
}

.hot-dish-item:hover {
  transform: translateY(-3px);
  box-shadow: 0 4px 12px rgba(0, 0, 0, 0.08);
}

.hot-dish-img {
  width: 100%;
  height: 100px;
  border-radius: 8px;
}

.hot-dish-placeholder {
  width: 100%;
  height: 100px;
  background: #f0f0f0;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 36px;
  border-radius: 8px;
}

.hot-dish-name {
  font-size: 13px;
  font-weight: 500;
  margin-top: 6px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.hot-dish-price {
  font-size: 15px;
  font-weight: 700;
  color: #e74c3c;
  margin-top: 2px;
}

.empty-state {
  padding: 40px 0;
}

.loading-state {
  padding: 20px;
}
</style>
