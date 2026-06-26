import { createRouter, createWebHashHistory } from 'vue-router'

const routes = [
  {
    path: '/',
    redirect: '/admin/campaigns'
  },
  {
    path: '/admin',
    redirect: '/admin/campaigns'
  },
  {
    path: '/admin/campaigns',
    name: 'CampaignList',
    component: () => import('../views/admin/CampaignList.vue'),
    meta: { title: '广告投放管理' }
  },
  {
    path: '/admin/campaigns/new',
    name: 'CampaignCreate',
    component: () => import('../views/admin/CampaignCreate.vue'),
    meta: { title: '创建广告投放' }
  },
  {
    path: '/admin/campaigns/:id/report',
    name: 'CampaignReport',
    component: () => import('../views/admin/CampaignReport.vue'),
    meta: { title: '投放数据报表' }
  },
  {
    path: '/admin/crowd',
    redirect: '/admin/campaigns'
  },
  {
    path: '/admin/benchmark',
    redirect: '/benchmark'
  },
  {
    path: '/admin/report',
    redirect: '/admin/campaigns'
  },
  {
    path: '/dashboard',
    name: 'RealtimeBoard',
    component: () => import('../views/dashboard/RealTimeBoard.vue'),
    meta: { title: '实时数据看板' }
  },
  {
    path: '/dashboard/heatmap',
    name: 'HeatmapBoard',
    component: () => import('../views/dashboard/HeatmapBoard.vue'),
    meta: { title: '页面热力图' }
  },
  {
    path: '/dashboard/my-data',
    name: 'MyDataBoard',
    component: () => import('../views/dashboard/MyDataBoard.vue'),
    meta: { title: '我的数据量' }
  },
  {
    path: '/benchmark',
    name: 'StorageBenchmark',
    component: () => import('../views/StorageBenchmark.vue'),
    meta: { title: '存储性能对比' }
  },
  {
    path: '/benchmark/stress',
    name: 'BenchmarkStress',
    component: () => import('../views/BenchmarkStress.vue'),
    meta: { title: '压测染色', requiresAuth: false }
  }
]

const router = createRouter({
  history: createWebHashHistory(),
  routes
})

export default router
