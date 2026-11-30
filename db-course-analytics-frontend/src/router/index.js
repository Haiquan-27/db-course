import { createRouter, createWebHashHistory } from 'vue-router'

/**
 * 七个分析页面。侧栏顺序 = 这门课的讲解顺序：
 * 先看整体（总览），再逐类分析（事件 → 漏斗 → 分布 → 排行榜 → 留存），
 * 最后是热力。留存页里带着"单用户点查"——那个明显更慢的面板是有意放在
 * 最后一个分析页的（见 views/analytics/Retention.vue）。
 */
const routes = [
  { path: '/', redirect: '/overview' },
  {
    path: '/overview',
    name: 'Overview',
    component: () => import('../views/analytics/Overview.vue'),
    meta: { title: '总览' }
  },
  {
    path: '/events',
    name: 'Events',
    component: () => import('../views/analytics/Events.vue'),
    meta: { title: '事件分析' }
  },
  {
    path: '/funnel',
    name: 'Funnel',
    component: () => import('../views/analytics/Funnel.vue'),
    meta: { title: '漏斗分析' }
  },
  {
    path: '/distribution',
    name: 'Distribution',
    component: () => import('../views/analytics/Distribution.vue'),
    meta: { title: '分布分析' }
  },
  {
    path: '/leaderboard',
    name: 'Leaderboard',
    component: () => import('../views/analytics/Leaderboard.vue'),
    meta: { title: '排行榜' }
  },
  {
    path: '/retention',
    name: 'Retention',
    component: () => import('../views/analytics/Retention.vue'),
    meta: { title: '留存分析' }
  },
  {
    path: '/heatmap',
    name: 'Heatmap',
    component: () => import('../views/analytics/Heatmap.vue'),
    meta: { title: '点击热力' }
  },
  { path: '/:pathMatch(.*)*', redirect: '/overview' }
]

export default createRouter({
  history: createWebHashHistory(),
  routes
})
