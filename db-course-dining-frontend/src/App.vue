<template>
  <el-container class="app-container">
    <el-header class="app-header">
      <div class="header-inner">
        <div class="logo-area" @click="$router.push('/')">
          <span class="logo-icon">&#127860;</span>
          <span class="logo-text">美食点餐</span>
        </div>
        <div class="search-area">
          <el-input
            v-model="searchKeyword"
            placeholder="搜索餐厅或菜品"
            prefix-icon="Search"
            clearable
            class="header-search"
            @keyup.enter="doSearch"
          >
            <template #append>
              <el-button @click="doSearch">
                <el-icon><Search /></el-icon>
              </el-button>
            </template>
          </el-input>
        </div>
        <div class="backend-switcher-area">
          <DiningBackendSwitcher />
        </div>
        <div class="student-id-wrap">
          <StudentIdInput />
        </div>
        <div class="nav-area">
          <el-button text @click="$router.push('/')">首页</el-button>
          <el-button text circle @click="$router.push('/cart')" aria-label="购物车">
            <el-badge :value="cartStore.itemCount" :max="99" :hidden="cartStore.itemCount === 0">
              <el-icon><ShoppingCart /></el-icon>
            </el-badge>
          </el-button>
          <template v-if="userStore.isLoggedIn">
            <el-dropdown @command="handleUserCommand">
              <el-button text>
                {{ userStore.nickname || '用户' }}
                <el-icon><ArrowDown /></el-icon>
              </el-button>
              <template #dropdown>
                <el-dropdown-menu>
                  <el-dropdown-item command="profile">个人中心</el-dropdown-item>
                  <el-dropdown-item command="orders">我的订单</el-dropdown-item>
                  <el-dropdown-item command="logout" divided>退出登录</el-dropdown-item>
                </el-dropdown-menu>
              </template>
            </el-dropdown>
          </template>
          <template v-else>
            <el-button text @click="$router.push('/login')">登录</el-button>
            <el-button type="primary" @click="$router.push('/register')">注册</el-button>
          </template>
        </div>
      </div>
    </el-header>
    <el-main class="app-main">
      <router-view />
    </el-main>
    <el-footer class="app-footer">
      <div class="footer-inner">
        <p>&copy; 2026 美食点餐平台 - 数据库课程教学项目</p>
      </div>
    </el-footer>
  </el-container>
</template>

<script setup>
import { ref, inject } from 'vue'
import { useRouter } from 'vue-router'
import { useUserStore } from '@/stores/user'
import { useCartStore } from '@/stores/cart'
import { Search, ArrowDown, ShoppingCart } from '@element-plus/icons-vue'
import DiningBackendSwitcher from '@/components/DiningBackendSwitcher.vue'
import StudentIdInput from '@/components/StudentIdInput.vue'

const router = useRouter()
const userStore = useUserStore()
const cartStore = useCartStore()
const tracker = inject('$tracker')

const searchKeyword = ref('')

function doSearch() {
  if (!searchKeyword.value.trim()) return
  tracker?.track('search', {
    element_id: 'header_search',
    extra_data: { keyword: searchKeyword.value }
  })
  router.push({ path: '/search', query: { kw: searchKeyword.value } })
}

function handleUserCommand(command) {
  if (command === 'profile') {
    router.push('/profile')
  } else if (command === 'orders') {
    router.push('/profile/orders')
  } else if (command === 'logout') {
    userStore.logout()
    tracker?.setUserId('')
    router.push('/')
  }
}
</script>

<style scoped>
.app-container {
  min-height: 100vh;
  display: flex;
  flex-direction: column;
}

.app-header {
  background: #fff;
  border-bottom: 1px solid #e4e7ed;
  padding: 0;
  box-shadow: 0 1px 4px rgba(0, 0, 0, 0.06);
  position: sticky;
  top: 0;
  z-index: 100;
}

.header-inner {
  max-width: 1200px;
  margin: 0 auto;
  display: flex;
  align-items: center;
  height: 60px;
  padding: 0 20px;
  gap: 20px;
}

.logo-area {
  display: flex;
  align-items: center;
  gap: 6px;
  cursor: pointer;
  flex-shrink: 0;
}

.logo-icon {
  font-size: 26px;
}

.logo-text {
  font-size: 20px;
  font-weight: 700;
  color: #e67e22;
}

.search-area {
  flex: 1;
  max-width: 480px;
  min-width: 160px;
}

.header-search :deep(.el-input__wrapper) {
  border-radius: 20px 0 0 20px;
}

.header-search :deep(.el-input-group__append) {
  border-radius: 0 20px 20px 0;
}

.nav-area {
  display: flex;
  align-items: center;
  gap: 4px;
  flex-shrink: 0;
  margin-left: auto;
}

.app-main {
  flex: 1;
  background: #f5f7fa;
  padding: 0;
}

.app-footer {
  background: #2c3e50;
  color: #bdc3c7;
  text-align: center;
  padding: 20px;
  height: auto;
}

.footer-inner p {
  margin: 0;
  font-size: 14px;
}
</style>
