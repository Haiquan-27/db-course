<template>
  <el-container class="app-shell">
    <!-- 侧栏 -->
    <el-aside :width="sidebarWidth" class="app-sidebar">
      <div class="sidebar-header">
        <div class="brand-logo" v-show="!isCollapsed">
          <svg viewBox="0 0 48 48" width="32" height="32" fill="none">
            <rect width="48" height="48" rx="10" fill="#409EFF" />
            <path d="M12 32V22m8 10V14m8 18v-7m8 7V19" stroke="#fff" stroke-width="3"
                  stroke-linecap="round" />
          </svg>
          <div class="brand-text-wrapper">
            <span class="brand-text">用户行为分析平台</span>
            <span class="brand-subtitle">Big Data Course</span>
          </div>
        </div>
        <div class="brand-logo-collapsed" v-show="isCollapsed">
          <svg viewBox="0 0 48 48" width="32" height="32" fill="none">
            <rect width="48" height="48" rx="10" fill="#409EFF" />
            <path d="M12 32V22m8 10V14m8 18v-7m8 7V19" stroke="#fff" stroke-width="3"
                  stroke-linecap="round" />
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
        <div class="menu-section" v-show="!isCollapsed">
          <div class="menu-section-header">
            <span class="section-accent accent-overview"></span>
            <span>总览</span>
          </div>
        </div>
        <el-menu-item index="/overview">
          <el-icon><Odometer /></el-icon>
          <template #title>总览</template>
        </el-menu-item>

        <div class="menu-divider" v-show="!isCollapsed"></div>

        <div class="menu-section" v-show="!isCollapsed">
          <div class="menu-section-header">
            <span class="section-accent accent-analysis"></span>
            <span>分析</span>
          </div>
        </div>
        <el-menu-item index="/events">
          <el-icon><DataLine /></el-icon>
          <template #title>事件分析</template>
        </el-menu-item>
        <el-menu-item index="/funnel">
          <el-icon><Filter /></el-icon>
          <template #title>漏斗分析</template>
        </el-menu-item>
        <el-menu-item index="/distribution">
          <el-icon><PieChart /></el-icon>
          <template #title>分布分析</template>
        </el-menu-item>
        <el-menu-item index="/leaderboard">
          <el-icon><Trophy /></el-icon>
          <template #title>排行榜</template>
        </el-menu-item>
        <el-menu-item index="/retention">
          <el-icon><Refresh /></el-icon>
          <template #title>留存分析</template>
        </el-menu-item>
        <el-menu-item index="/heatmap">
          <el-icon><MapLocation /></el-icon>
          <template #title>点击热力</template>
        </el-menu-item>
      </el-menu>

      <div class="sidebar-collapse" @click="isCollapsed = !isCollapsed">
        <el-icon :size="16">
          <Fold v-if="!isCollapsed" />
          <Expand v-else />
        </el-icon>
      </div>
    </el-aside>

    <el-container class="app-right">
      <el-header class="app-header" :class="{ 'header-collapsed': isCollapsed }">
        <div class="header-left">
          <el-breadcrumb separator="→" class="app-breadcrumb">
            <el-breadcrumb-item :to="{ path: '/overview' }">首页</el-breadcrumb-item>
            <el-breadcrumb-item v-if="route.meta?.title">{{ route.meta.title }}</el-breadcrumb-item>
          </el-breadcrumb>
        </div>
        <div class="header-right">
          <!--
            时间窗放在顶栏而不是各页面里：数据是 T+1 的，同一个时刻所有页面必须
            看同一个区间，否则"总览说有 12 万 DAU、事件页说 9 万"这种对不上账的
            问题会反复出现，而两边其实都没错。
          -->
          <el-date-picker
            v-model="range"
            type="daterange"
            size="small"
            unlink-panels
            value-format="YYYY-MM-DD"
            range-separator="→"
            start-placeholder="开始日期"
            end-placeholder="结束日期"
            :clearable="false"
            class="header-range"
          />
          <!--
            "数据截至"必须报**最新有数据的一天**（meta 里的 dataThrough），不是查询
            窗口的结束日。默认窗口是"昨天为止"，二者通常一致；但一旦窗口结束日
            落在还没有分区的那天，标签会显示一个并不存在的日期 —— 用户会以为数据丢了。
          -->
          <el-tooltip v-if="store.window" placement="bottom" :content="windowTip">
            <el-tag size="small" type="info" effect="plain" class="data-asof">
              数据截至 {{ store.dataThrough || store.window.to }}
            </el-tag>
          </el-tooltip>
          <a v-if="grafanaUrl" :href="grafanaUrl" target="_blank" rel="noopener" class="header-link">
            <el-icon><Monitor /></el-icon>
            <span>监控</span>
          </a>
          <!--
            时钟必须写明是**浏览器本地时间**。分区与图表横轴按 UTC 切（每个页面的脚注
            都在提醒这件事），而顶栏这个数字默认是本地时区 —— 差 8 小时。不标出来的话，
            会有人拿它去对"数据截至"那个分区日期，把 T+1 算成 T+2 或者反过来。
          -->
          <el-tooltip placement="bottom" :content="clockTip">
            <div class="header-time">{{ currentTime }}<span class="header-tz">本地</span></div>
          </el-tooltip>
        </div>
      </el-header>

      <el-main class="app-main">
        <router-view />
      </el-main>
    </el-container>
  </el-container>
</template>

<script setup>
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { useRoute } from 'vue-router'
import {
  DataLine, Expand, Filter, Fold, MapLocation, Monitor, Odometer, PieChart, Refresh, Trophy
} from '@element-plus/icons-vue'
import { useAnalyticsStore } from './stores/analytics'

const route = useRoute()
const store = useAnalyticsStore()

const isCollapsed = ref(false)
const currentTime = ref('')

const sidebarWidth = computed(() => (isCollapsed.value ? '64px' : '220px'))

/** 顶栏区间与 store 双向绑定：store 是唯一事实来源，页面只读它。 */
const range = computed({
  get: () => (store.from && store.to ? [store.from, store.to] : null),
  set: (v) => {
    if (Array.isArray(v) && v.length === 2) {
      store.from = v[0]
      store.to = v[1]
    }
  }
})

const windowTip = computed(() => {
  const w = store.window
  if (!w) return ''
  // 用户改过区间之后要显示他选的区间，而不是服务端默认窗口 —— 否则标签
  // 说"数据截至 X"、提示却说另一个窗口，两个日期对不上。
  const from = store.from || w.from
  const to = store.to || w.to
  const through = store.dataThrough
  const behind = through && to > through ? `（窗口结束日 ${to} 还没有分区）` : ''
  return `查询窗口：${from} ~ ${to}${behind}。最新有数据的一天：${through || to}。分区按 UTC 切，整体时效 T+1。`
})

/** Grafana 只在部署时配了才显示链接 —— 写死一个打不开的地址比不显示更糟。 */
const grafanaUrl = import.meta.env.VITE_GRAFANA_URL || ''

/** 浏览器所在时区（形如 UTC+8）。 */
const tzLabel = computed(() => {
  const off = -Math.round(new Date().getTimezoneOffset() / 60)
  return `UTC${off >= 0 ? '+' : ''}${off}`
})

const clockTip = computed(() => {
  const off = -Math.round(new Date().getTimezoneOffset() / 60)
  const gap = off === 0
    ? '本地时区就是 UTC，读数可以直接与图表横轴对齐。'
    : `本地比 UTC 快 ${off} 小时，换算到分区口径要减掉这个差值。`
  return `浏览器本地时间（${tzLabel.value}）。数据分区与图表横轴按 UTC 切 —— ${gap}`
})

function updateTime() {
  currentTime.value = new Date().toLocaleString('zh-CN', {
    year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
    hour12: false
  })
}

let timeTimer = null
onMounted(() => {
  updateTime()
  timeTimer = setInterval(updateTime, 1000)
  store.loadMeta()
})
onUnmounted(() => clearInterval(timeTimer))
</script>

<style>
* { margin: 0; padding: 0; box-sizing: border-box; }

html, body, #app { height: 100%; width: 100%; overflow: hidden; }

body {
  font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial,
               'Noto Sans SC', 'PingFang SC', 'Microsoft YaHei', sans-serif;
  -webkit-font-smoothing: antialiased;
  -moz-osx-font-smoothing: grayscale;
  background: #f0f2f5;
}

::-webkit-scrollbar { width: 6px; height: 6px; }
::-webkit-scrollbar-track { background: transparent; }
::-webkit-scrollbar-thumb { background: #d0d5dd; border-radius: 3px; }
::-webkit-scrollbar-thumb:hover { background: #b0b5bd; }
</style>

<style scoped>
.app-shell { height: 100vh; width: 100vw; }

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
  border-bottom: 1px solid rgba(255, 255, 255, 0.06);
  flex-shrink: 0;
}

.brand-logo { display: flex; align-items: center; gap: 10px; }
.brand-text-wrapper { display: flex; flex-direction: column; }
.brand-text {
  font-size: 15px;
  font-weight: 700;
  color: #fff;
  white-space: nowrap;
  letter-spacing: 0.5px;
  line-height: 1.2;
}
.brand-subtitle {
  font-size: 10px;
  color: rgba(255, 255, 255, 0.45);
  letter-spacing: 2px;
  text-transform: uppercase;
  line-height: 1.2;
  margin-top: 1px;
}
.brand-logo-collapsed { display: flex; align-items: center; justify-content: center; }

.sidebar-menu {
  flex: 1;
  border-right: none;
  padding-top: 4px;
  overflow-y: auto;
  overflow-x: hidden;
}

.sidebar-menu .el-menu-item {
  height: 46px;
  line-height: 46px;
  margin: 2px 8px;
  border-radius: 8px;
  transition: all 0.2s;
}
.sidebar-menu .el-menu-item:hover { background-color: rgba(255, 255, 255, 0.08) !important; }
.sidebar-menu .el-menu-item.is-active {
  background: linear-gradient(135deg, #409EFF, #3375b9) !important;
  color: #fff !important;
  box-shadow: 0 4px 12px rgba(64, 158, 255, 0.3);
}
.sidebar-menu .el-menu-item .el-icon { font-size: 18px; margin-right: 8px; }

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
.accent-overview { background: #409EFF; }
.accent-analysis { background: #67C23A; }
.menu-divider { height: 1px; background: rgba(255, 255, 255, 0.08); margin: 4px 20px; }

.sidebar-collapse {
  height: 44px;
  display: flex;
  align-items: center;
  justify-content: center;
  border-top: 1px solid rgba(255, 255, 255, 0.06);
  cursor: pointer;
  color: rgba(255, 255, 255, 0.45);
  flex-shrink: 0;
  transition: color 0.2s;
}
.sidebar-collapse:hover { color: rgba(255, 255, 255, 0.85); }

.app-right { display: flex; flex-direction: column; overflow: hidden; }

.app-header {
  height: 56px;
  background: #fff;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 24px;
  box-shadow: 0 1px 4px rgba(0, 0, 0, 0.04);
  flex-shrink: 0;
  z-index: 50;
}
.header-left { display: flex; align-items: center; }
.app-breadcrumb { font-size: 14px; }
.app-breadcrumb :deep(.el-breadcrumb__inner) { color: #909399; }
.app-breadcrumb :deep(.el-breadcrumb__inner.is-link) { color: #606266; font-weight: 500; }
.app-breadcrumb :deep(.el-breadcrumb__inner.is-link:hover) { color: #409EFF; }

.header-right { display: flex; align-items: center; gap: 14px; }
.header-range { width: 240px; }
.data-asof { font-variant-numeric: tabular-nums; }
.header-link {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 13px;
  color: #606266;
  text-decoration: none;
}
.header-link:hover { color: #409EFF; }
.header-time {
  font-size: 13px;
  color: #909399;
  font-variant-numeric: tabular-nums;
}
.header-tz {
  margin-left: 4px;
  font-size: 11px;
  color: #C0C4CC;
}

.app-main {
  flex: 1;
  overflow-y: auto;
  overflow-x: hidden;
  padding: 20px 24px 32px;
  background: #f0f2f5;
}
</style>
