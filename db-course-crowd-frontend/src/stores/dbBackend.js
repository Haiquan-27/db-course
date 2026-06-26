import { defineStore } from 'pinia'
import { ref, computed } from 'vue'

/**
 * 数据库后端选择器 (教学入口)
 *
 * 在前端选中一个存储后端 (hbase / mysql / neo4j / mongo)，
 * 通过 axios 请求拦截器在每个请求上注入 `X-DB-Backend` header，
 * 由 nginx-strategy 按该 header 路由到对应 crowd-api 实例
 * (每个实例在启动时激活一个 Spring @Profile，运行时不可切换)。
 *
 * 默认 'hbase'，选择持久化到 localStorage。
 */
export const DB_BACKENDS = [
  { value: 'hbase', label: 'HBase', desc: '列式存储，适合人群包标签宽表' },
  { value: 'mysql', label: 'MySQL', desc: '关系型数据库，行存基准对照' },
  { value: 'neo4j', label: 'Neo4j', desc: '图数据库，社交关系 / N 度扩展' },
  { value: 'mongo', label: 'MongoDB', desc: '文档型存储，广告创意 JSON 读' }
]

const STORAGE_KEY = 'crowd:db-backend'
const DEFAULT_BACKEND = 'hbase'

function loadFromStorage() {
  try {
    const v = localStorage.getItem(STORAGE_KEY)
    if (v && DB_BACKENDS.some(b => b.value === v)) return v
  } catch (e) {
    // localStorage 可能不可用 (隐私模式)，忽略
  }
  return DEFAULT_BACKEND
}

export const useDbBackendStore = defineStore('dbBackend', () => {
  const backend = ref(loadFromStorage())

  const current = computed(() =>
    DB_BACKENDS.find(b => b.value === backend.value) || DB_BACKENDS[0]
  )

  function set(value) {
    if (!DB_BACKENDS.some(b => b.value === value)) {
      console.warn('[dbBackend] unknown backend:', value, 'fallback to', DEFAULT_BACKEND)
      value = DEFAULT_BACKEND
    }
    backend.value = value
    try {
      localStorage.setItem(STORAGE_KEY, value)
    } catch (e) {
      // ignore persistence errors
    }
  }

  return {
    backend,
    current,
    set
  }
})
