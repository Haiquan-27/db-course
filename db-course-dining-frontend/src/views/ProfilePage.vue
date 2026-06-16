<template>
  <div class="profile-page">
    <div class="page-body">
      <h1 class="page-title">个人中心</h1>

      <el-row :gutter="24">
        <el-col :xs="24" :md="8">
          <!-- 用户信息卡片 -->
          <el-card class="profile-card">
            <div class="profile-avatar">
              <el-avatar :size="80" :icon="UserFilled" />
            </div>
            <h2 class="profile-name">{{ userStore.nickname || '未设置昵称' }}</h2>
            <p class="profile-phone" v-if="profileData?.phone">
              手机号：{{ profileData.phone }}
            </p>
            <p class="profile-location" v-if="profileData?.city || profileData?.district">
              {{ profileData.city || '' }} {{ profileData.district || '' }}
            </p>
            <el-divider />
            <div class="profile-stats">
              <div class="stat-item">
                <span class="stat-value">{{ stats.orderCount || 0 }}</span>
                <span class="stat-label">总订单</span>
              </div>
              <div class="stat-item">
                <span class="stat-value">{{ stats.favoriteCount || 0 }}</span>
                <span class="stat-label">收藏</span>
              </div>
              <div class="stat-item">
                <span class="stat-value">{{ stats.viewCount || 0 }}</span>
                <span class="stat-label">浏览</span>
              </div>
            </div>
            <el-divider />
            <el-button style="width: 100%" @click="$router.push('/profile/orders')">
              查看订单历史
            </el-button>
            <el-button
              type="danger"
              plain
              style="width: 100%; margin-top: 8px"
              @click="handleLogout"
            >
              退出登录
            </el-button>
          </el-card>
        </el-col>

        <el-col :xs="24" :md="16">
          <!-- 偏好设置 -->
          <el-card class="section-card">
            <template #header>
              <span>口味偏好</span>
            </template>
            <el-form label-position="top">
              <el-form-item label="偏好菜系">
                <el-checkbox-group v-model="prefs.cuisine_tags">
                  <el-checkbox label="火锅" value="火锅" />
                  <el-checkbox label="川菜" value="川菜" />
                  <el-checkbox label="粤菜" value="粤菜" />
                  <el-checkbox label="日料" value="日料" />
                  <el-checkbox label="西餐" value="西餐" />
                  <el-checkbox label="烧烤" value="烧烤" />
                  <el-checkbox label="快餐" value="快餐" />
                </el-checkbox-group>
              </el-form-item>
              <el-form-item label="口味偏好">
                <el-checkbox-group v-model="prefs.taste_tags">
                  <el-checkbox label="辣" value="辣" />
                  <el-checkbox label="麻" value="麻" />
                  <el-checkbox label="鲜" value="鲜" />
                  <el-checkbox label="甜" value="甜" />
                  <el-checkbox label="清淡" value="清淡" />
                  <el-checkbox label="酸" value="酸" />
                </el-checkbox-group>
              </el-form-item>
              <el-form-item label="就餐场景">
                <el-checkbox-group v-model="prefs.meal_scenes">
                  <el-checkbox label="solo" value="solo">一人食</el-checkbox>
                  <el-checkbox label="family" value="family">家庭聚餐</el-checkbox>
                  <el-checkbox label="business" value="business">商务宴请</el-checkbox>
                  <el-checkbox label="date" value="date">约会</el-checkbox>
                  <el-checkbox label="friends" value="friends">朋友聚会</el-checkbox>
                </el-checkbox-group>
              </el-form-item>
              <el-form-item>
                <el-button
                  type="primary"
                  :loading="savingPrefs"
                  @click="handleSavePrefs"
                >
                  保存偏好
                </el-button>
              </el-form-item>
            </el-form>
          </el-card>
        </el-col>
      </el-row>
    </div>
  </div>
</template>

<script setup>
import { ref, reactive, onMounted, inject } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import { UserFilled } from '@element-plus/icons-vue'
import { useUserStore } from '@/stores/user'
import { getUserBehavior } from '@/api/user'

const router = useRouter()
const route = useRoute()
const userStore = useUserStore()
const tracker = inject('$tracker')

const profileData = ref(null)
const stats = reactive({
  orderCount: 0,
  favoriteCount: 0,
  viewCount: 0
})
const savingPrefs = ref(false)

const prefs = reactive({
  cuisine_tags: [],
  taste_tags: [],
  meal_scenes: []
})

onMounted(async () => {
  if (!userStore.isLoggedIn) {
    ElMessage.warning('请先登录')
    router.push({ path: '/login', query: { redirect: route.fullPath } })
    return
  }
  tracker?.track('page_view', { page_url: window.location.href })
  await loadProfile()
})

async function loadProfile() {
  const data = await userStore.fetchProfile()
  if (data) {
    profileData.value = data
    if (data.preferences) {
      prefs.cuisine_tags = data.preferences.cuisine_tags || []
      prefs.taste_tags = data.preferences.taste_tags || []
      prefs.meal_scenes = data.preferences.meal_scenes || []
    }
  }
  try {
    const res = await getUserBehavior()
    if (res.data.code === 0) {
      const behavior = res.data.data
      stats.orderCount = behavior?.order_stats?.total || 0
      stats.viewCount = behavior?.recent_views?.length || 0
    }
  } catch (e) {
    // ignore
  }
}

async function handleSavePrefs() {
  savingPrefs.value = true
  try {
    await userStore.updatePreferences({
      cuisine_tags: prefs.cuisine_tags,
      taste_tags: prefs.taste_tags,
      meal_scenes: prefs.meal_scenes
    })
    ElMessage.success('偏好设置已保存')
  } catch (e) {
    ElMessage.error('保存失败')
  } finally {
    savingPrefs.value = false
  }
}

function handleLogout() {
  userStore.logout()
  tracker?.setUserId('')
  ElMessage.success('已退出登录')
  router.push('/')
}
</script>

<style scoped>
.profile-page {
  background: #f5f7fa;
  min-height: 100vh;
}

.page-body {
  max-width: 1200px;
  margin: 0 auto;
  padding: 24px 20px;
}

.page-title {
  font-size: 22px;
  font-weight: 600;
  margin: 0 0 20px;
}

.profile-card {
  text-align: center;
  margin-bottom: 16px;
}

.profile-avatar {
  margin-bottom: 12px;
}

.profile-name {
  margin: 0 0 4px;
  font-size: 20px;
  font-weight: 600;
}

.profile-phone,
.profile-location {
  font-size: 14px;
  color: #7f8c8d;
  margin: 0 0 4px;
}

.profile-stats {
  display: flex;
  justify-content: space-around;
}

.stat-item {
  display: flex;
  flex-direction: column;
  align-items: center;
}

.stat-value {
  font-size: 22px;
  font-weight: 700;
  color: #e67e22;
}

.stat-label {
  font-size: 12px;
  color: #95a5a6;
}

.section-card {
  margin-bottom: 16px;
}
</style>
