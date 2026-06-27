import { createApp } from 'vue'
import { createPinia } from 'pinia'
import ElementPlus from 'element-plus'
import 'element-plus/dist/index.css'
import zhCn from 'element-plus/dist/locale/zh-cn.mjs'
import App from './App.vue'
import router from './router'
import { DineTracker } from './sdk/dine-tracker'
import { useStorageConfigStore } from './stores/storageConfig'

const app = createApp(App)
const pinia = createPinia()

app.use(pinia)
app.use(ElementPlus, { locale: zhCn })

// 每次进站清空 session：必须在 router 初始化前同步执行，保证守卫在首次冷启动导航
// 就能检测到 isComplete===false，强制跳转 /select-backend
// （store.last 独立持久化，SelectBackend 仍能回填上次选择 —— resetSession 不清 last）
useStorageConfigStore().resetSession()

app.use(router)

// 创建埋点 SDK 实例
const tracker = new DineTracker({
  apiBase: '/api/v1',
  trackEndpoint: '/api/v1/track/event',
  autoTrack: true,
  batchSize: 10,
  flushInterval: 5000
})

tracker.setHeadersProvider(() => {
  const s = useStorageConfigStore()
  const sess = s.session
  if (!sess) return {}
  return {
    'X-Dining-Cache': sess.dining,
    'X-Crowd-Backend': sess.crowd,
    'X-Graph-Backend': sess.graph,
    'X-Ad-Backend': sess.ad,
  }
})

app.provide('$tracker', tracker)
app.config.globalProperties.$tracker = tracker

// Expose tracker globally for debugging / external scripts
window.dineSdk = tracker
window.DineTracker = DineTracker

app.mount('#app')
