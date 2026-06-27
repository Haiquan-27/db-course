<template>
  <el-container class="app-shell">
    <!-- Left Sidebar -->
    <el-aside :width="sidebarWidth" class="app-sidebar">
      <div class="sidebar-header">
        <div class="brand-logo" v-show="!isCollapsed">
          <svg viewBox="0 0 48 48" width="32" height="32" fill="none">
            <rect width="48" height="48" rx="10" fill="#409EFF"/>
            <path d="M14 18h20v4H14zm0 8h14v4H14zm18 0h-2v4h2z" fill="#fff" opacity="0.9"/>
          </svg>
          <div class="brand-text-wrapper">
            <span class="brand-text">人群包广告平台</span>
            <span class="brand-subtitle">CDP Course</span>
          </div>
        </div>
        <div class="brand-logo-collapsed" v-show="isCollapsed">
          <svg viewBox="0 0 48 48" width="32" height="32" fill="none">
            <rect width="48" height="48" rx="10" fill="#409EFF"/>
            <path d="M14 18h20v4H14zm0 8h14v4H14zm18 0h-2v4h2z" fill="#fff" opacity="0.9"/>
          </svg>
        </div>
      </div>

      <el-menu
        :default-active="route.path"
        :collapse="isCollapsed"
        router
        background-color="#001529"
        text-color="rgba(255,255,255,0.65)"
        active-text-color="#fff"
        class="sidebar-menu"
      >
        <!-- Group 1: 广告投放 -->
        <div class="menu-section" v-show="!isCollapsed">
          <div class="menu-section-header">
            <span class="section-accent accent-admin"></span>
            <span>广告投放</span>
          </div>
        </div>
        <el-menu-item index="/admin/campaigns">
          <el-icon><Promotion /></el-icon>
          <template #title>广告管理</template>
        </el-menu-item>

        <!-- Divider -->
        <div class="menu-divider" v-show="!isCollapsed"></div>

        <!-- Group 2: 系统监控 -->
        <div class="menu-section" v-show="!isCollapsed">
          <div class="menu-section-header">
            <span class="section-accent accent-monitor"></span>
            <span>系统监控</span>
          </div>
        </div>
        <el-menu-item index="/dashboard">
          <el-icon><Odometer /></el-icon>
          <template #title>数据看板</template>
        </el-menu-item>
        <el-menu-item index="/dashboard/my-data">
          <el-icon><DataLine /></el-icon>
          <template #title>我的数据量</template>
        </el-menu-item>
        <el-menu-item index="/dashboard/heatmap">
          <el-icon><MapLocation /></el-icon>
          <template #title>页面热力图</template>
        </el-menu-item>
        <el-menu-item index="/benchmark">
          <el-icon><TrendCharts /></el-icon>
          <template #title>性能对比</template>
        </el-menu-item>
        <el-menu-item index="/benchmark/stress">
          <el-icon><Histogram /></el-icon>
          <template #title>压测控制</template>
        </el-menu-item>
      </el-menu>

      <div class="sidebar-collapse" @click="isCollapsed = !isCollapsed">
        <el-icon :size="16">
          <Fold v-if="!isCollapsed" />
          <Expand v-else />
        </el-icon>
      </div>
    </el-aside>

    <!-- Right Area -->
    <el-container class="app-right">
      <!-- Top Header -->
      <el-header class="app-header" :class="{ 'header-collapsed': isCollapsed }">
        <div class="header-left">
          <el-breadcrumb separator="→" class="app-breadcrumb">
            <el-breadcrumb-item :to="{ path: '/' }">首页</el-breadcrumb-item>
            <el-breadcrumb-item v-if="route.meta?.title">{{ route.meta.title }}</el-breadcrumb-item>
          </el-breadcrumb>
        </div>
        <div class="header-right">
          <!-- 学生 ID 输入 (全局，替代 SSO；后端拼表名 db_course_crowd_<id> 等) -->
          <div class="student-id-wrap">
            <el-tooltip placement="bottom" :show-after="300">
              <template #content>
                <div style="max-width: 260px; line-height: 1.6;">
                  输入你的 ID（如 t01）。所有请求会带 <code>X-Student-Id</code> header，
                  后端据此拼出你的库名/表名/topic/目录
                  (<code>db_course_crowd_<span class="id-ph">你的ID</span></code> /
                  <code>crowd:<span class="id-ph">你的ID</span>_packet</code> /
                  <code>track-raw-<span class="id-ph">你的ID</span></code> 等)，
                  实现"全公用中间件 + 按 ID 隔离数据"。
                </div>
              </template>
              <div class="student-id-inner">
                <el-icon :size="14"><User /></el-icon>
                <span class="student-id-label">我的ID</span>
                <el-input
                  v-model="studentIdProxy"
                  size="small"
                  placeholder="如 t01"
                  class="student-id-input"
                  @change="handleStudentIdChange"
                />
              </div>
            </el-tooltip>
          </div>
          <!-- 数据库后端选择器 (教学入口：3 组对比选项卡) -->
          <DbBackendTabs />
          <div class="header-time">{{ currentTime }}</div>
          <el-dropdown trigger="click">
            <span class="user-avatar">
              <el-avatar :size="32" :src="avatarUrl" />
              <span class="user-name">管理员</span>
            </span>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item @click="handleLogout">退出登录</el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>
      </el-header>

      <!-- Main Content -->
      <el-main class="app-main">
        <router-view />
      </el-main>
    </el-container>
  </el-container>
</template>

<script setup>
import { ref, computed, onMounted, onUnmounted } from 'vue'
import { useRoute } from 'vue-router'
import { Promotion, Odometer, TrendCharts, Histogram, MapLocation, Fold, Expand, User, DataLine } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import { useStudentIdStore } from './stores/studentId'
import DbBackendTabs from './components/DbBackendTabs.vue'

const route = useRoute()
const isCollapsed = ref(false)
const currentTime = ref('')
const avatarUrl = ref('')

// 数据库后端的 store / dashboard 刷新逻辑已下沉到 DbBackendTabs 组件
const studentIdStore = useStudentIdStore()

// 学生 ID v-model 代理
const studentIdProxy = computed({
  get: () => studentIdStore.id,
  set: (v) => studentIdStore.set(v)
})
function handleStudentIdChange() {
  if (studentIdStore.hasId) {
    ElMessage.success(`已设置 ID: ${studentIdStore.id}`)
  }
}

// v-model 代理、TagType、handleBackendChange 已迁移到 DbBackendTabs 组件
// (切换后端后的 dashboard 刷新也在组件内通过 dashboardStore 触发)

const sidebarWidth = computed(() => isCollapsed.value ? '64px' : '220px')

function updateTime() {
  const now = new Date()
  currentTime.value = now.toLocaleString('zh-CN', {
    year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
    hour12: false
  })
}

let timeTimer = null

function handleLogout() {
  // Placeholder: in real app, clear auth and redirect
  localStorage.removeItem('token')
  localStorage.removeItem('userInfo')
  window.location.reload()
}

onMounted(() => {
  updateTime()
  timeTimer = setInterval(updateTime, 1000)
})

onUnmounted(() => {
  clearInterval(timeTimer)
})
</script>

<style>
/* Global reset and base */
* {
  margin: 0;
  padding: 0;
  box-sizing: border-box;
}

html, body, #app {
  height: 100%;
  width: 100%;
  overflow: hidden;
}

body {
  font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, 'Noto Sans SC', 'PingFang SC', 'Microsoft YaHei', sans-serif;
  -webkit-font-smoothing: antialiased;
  -moz-osx-font-smoothing: grayscale;
  background: #f0f2f5;
}

/* Scrollbar */
::-webkit-scrollbar { width: 6px; height: 6px; }
::-webkit-scrollbar-track { background: transparent; }
::-webkit-scrollbar-thumb { background: #d0d5dd; border-radius: 3px; }
::-webkit-scrollbar-thumb:hover { background: #b0b5bd; }
</style>

<style scoped>
.app-shell {
  height: 100vh;
  width: 100vw;
}

/* Sidebar */
.app-sidebar {
  background: #001529;
  display: flex;
  flex-direction: column;
  transition: width 0.25s ease;
  overflow: hidden;
  z-index: 100;
  position: relative;
}

.sidebar-header {
  height: 60px;
  display: flex;
  align-items: center;
  justify-content: center;
  border-bottom: 1px solid rgba(255,255,255,0.06);
  flex-shrink: 0;
}

.brand-logo {
  display: flex;
  align-items: center;
  gap: 10px;
}

.brand-text-wrapper {
  display: flex;
  flex-direction: column;
}

.brand-text {
  font-size: 16px;
  font-weight: 700;
  color: #fff;
  white-space: nowrap;
  letter-spacing: 0.5px;
  line-height: 1.2;
}

.brand-subtitle {
  font-size: 10px;
  color: rgba(255,255,255,0.45);
  letter-spacing: 2px;
  text-transform: uppercase;
  line-height: 1.2;
  margin-top: 1px;
}

.brand-logo-collapsed {
  display: flex;
  align-items: center;
  justify-content: center;
}

.sidebar-menu {
  flex: 1;
  border-right: none;
  padding-top: 4px;
  overflow-y: auto;
  overflow-x: hidden;
}

.sidebar-menu .el-menu-item {
  height: 48px;
  line-height: 48px;
  margin: 2px 8px;
  border-radius: 8px;
  transition: all 0.2s;
}

.sidebar-menu .el-menu-item:hover {
  background-color: rgba(255,255,255,0.08) !important;
}

.sidebar-menu .el-menu-item.is-active {
  background: linear-gradient(135deg, #409EFF, #3375b9) !important;
  color: #fff !important;
  box-shadow: 0 4px 12px rgba(64,158,255,0.3);
}

.sidebar-menu .el-menu-item .el-icon {
  font-size: 18px;
  margin-right: 8px;
}

.menu-section { margin-top: 8px; }

.menu-section-header {
  display: flex;
  align-items: center;
  padding: 12px 20px 4px;
  font-size: 11px;
  text-transform: uppercase;
  letter-spacing: 1px;
  color: #909399;
}

.section-accent { width: 4px; height: 14px; border-radius: 2px; margin-right: 8px; flex-shrink: 0; }
.accent-admin { background: #E6A23C; }
.accent-monitor { background: #409EFF; }

.menu-divider { height: 1px; background: rgba(255,255,255,0.08); margin: 4px 20px; }

.sidebar-collapse {
  height: 44px;
  display: flex;
  align-items: center;
  justify-content: center;
  border-top: 1px solid rgba(255,255,255,0.06);
  cursor: pointer;
  color: rgba(255,255,255,0.45);
  flex-shrink: 0;
  transition: color 0.2s;
}

.sidebar-collapse:hover {
  color: rgba(255,255,255,0.85);
}

/* Right area */
.app-right {
  display: flex;
  flex-direction: column;
  overflow: hidden;
}

/* Header */
.app-header {
  height: 56px;
  background: #fff;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 24px;
  box-shadow: 0 1px 4px rgba(0,0,0,0.04);
  flex-shrink: 0;
  z-index: 50;
  transition: margin-left 0.25s ease;
}

.header-left {
  display: flex;
  align-items: center;
}

.app-breadcrumb {
  font-size: 14px;
}

.app-breadcrumb :deep(.el-breadcrumb__inner) {
  color: #909399;
}

.app-breadcrumb :deep(.el-breadcrumb__inner.is-link) {
  color: #606266;
  font-weight: 500;
}

.app-breadcrumb :deep(.el-breadcrumb__inner.is-link:hover) {
  color: #409EFF;
}

.header-right {
  display: flex;
  align-items: center;
  gap: 16px;
}

/* 数据库后端选择器 UI 已下沉到 DbBackendTabs 组件 */

/* 学生 ID 输入 */
.student-id-wrap {
  display: flex;
  align-items: center;
}
.student-id-inner {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  background: linear-gradient(135deg, rgba(103,194,58,0.06), rgba(103,194,58,0.02));
  border: 1px solid rgba(103,194,58,0.18);
  border-radius: 8px;
}
.student-id-label {
  font-size: 12px;
  color: #606266;
  font-weight: 500;
  white-space: nowrap;
}
.student-id-input {
  width: 110px;
}
.student-id-input :deep(.el-input__wrapper) {
  box-shadow: none !important;
  background: transparent;
}
.id-ph {
  color: #c0c4cc;
  font-style: italic;
}

.header-time {
  font-size: 13px;
  color: #909399;
  font-variant-numeric: tabular-nums;
}

.user-avatar {
  display: flex;
  align-items: center;
  gap: 8px;
  cursor: pointer;
  padding: 2px 8px;
  border-radius: 6px;
  transition: background 0.2s;
}

.user-avatar:hover {
  background: #f5f7fa;
}

.user-name {
  font-size: 13px;
  color: #303133;
  font-weight: 500;
}

/* Main */
.app-main {
  flex: 1;
  overflow-y: auto;
  overflow-x: hidden;
  padding: 24px;
  background: #f0f2f5;
}
</style>
