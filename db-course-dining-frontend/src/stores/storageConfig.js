import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import request from '@/api/request'

/**
 * 存储后端会话/默认选择器 (Plan 2 Task 1)
 *
 * 两类状态：
 *  - session: 当前会话确认的 4 维后端组合（守卫拦截用户强制确认，axios 注入为请求头），
 *             null 表示尚未确认（守卫将拦截到选择页）
 *  - defaults: 公共默认组合（顶栏开关显示/修改，从后端 /admin/storage-default 拉取）
 *
 * 4 个维度（与 spec §3.2 / 后端 DefaultBackendService 一致）：
 *  - dining: 点餐查询缓存 (cached 有 Redis / nocached 纯 MySQL)
 *  - crowd:  人群包/推荐 (hbase / mysql)
 *  - graph:  图扩展 (neo4j / mysql-graph)
 *  - ad:     广告创意 (mongo / mysql-json)
 *
 * 持久化：
 *  - session 写 localStorage（key `dine:storage-session`），null 时清除；
 *  - last   写 localStorage（key `dine:storage-last`），用于 SelectBackend 的 picked 回填；
 *    resetSession 不清除 last（让"每次强制确认" + "默认勾选上次值"共存）。
 *  defaults 不持久化（每次刷新从后端拉，保证公共默认与全集群一致）。
 *
 * ApiResponse 解包：dining-api 与 crowd-api 都用 ApiResponse.success 包裹，返回形如
 *  `{code:0, data:{...}}`。dining-frontend 的 axios 响应拦截器返回原始 axios response
 *  （未解包），所以 request.get(...) resolve 值的 .data 是 ApiResponse，.data.data 才是
 *  负载。故读取为 `d.data.data.dining` / `c.data.data.crowd` 等。
 */

const SESSION_KEY = 'dine:storage-session'
const LAST_KEY = 'dine:storage-last'

// 维度 → 取值集合 + 默认（与 spec §3.2 / 后端 DefaultBackendService 一致）
export const DIM_OPTIONS = {
  dining: { label: '点餐缓存', fast: { value: 'cached',   label: '有 Redis' }, slow: { value: 'nocached', label: '纯 MySQL' } },
  crowd:  { label: '人群包/推荐', fast: { value: 'hbase', label: 'HBase' },   slow: { value: 'mysql',    label: 'MySQL' } },
  graph:  { label: '图扩展', fast: { value: 'neo4j',       label: 'Neo4j' },   slow: { value: 'mysql-graph', label: 'MySQL-CTE' } },
  ad:     { label: '广告创意', fast: { value: 'mongo',     label: 'Mongo' },   slow: { value: 'mysql-json',  label: 'MySQL-JSON' } },
}
const DEFAULTS = { dining: 'cached', crowd: 'hbase', graph: 'neo4j', ad: 'mongo' }
const ALL_VALUES = new Set([
  'cached','nocached','hbase','mysql','neo4j','mysql-graph','mongo','mysql-json'
])
const DIM_KEYS = ['dining', 'crowd', 'graph', 'ad']

function loadSession() {
  try {
    const raw = JSON.parse(localStorage.getItem(SESSION_KEY) || 'null')
    if (raw && DIM_KEYS.every(k => raw[k] && ALL_VALUES.has(raw[k]))) return raw
  } catch (e) {
    // localStorage 可能不可用 (隐私模式) / JSON 损坏，忽略
  }
  return null   // null = 未确认（守卫拦截）
}

function loadLast() {
  // 上次确认的选择（用于 SelectBackend 的 picked 回填，resetSession 不清除）
  try {
    const raw = JSON.parse(localStorage.getItem(LAST_KEY) || 'null')
    if (raw && DIM_KEYS.every(k => raw[k] && ALL_VALUES.has(raw[k]))) return raw
  } catch (e) {}
  return null
}

export const useStorageConfigStore = defineStore('storageConfig', () => {
  const session = ref(loadSession())                       // null 或 {dining,crowd,graph,ad}
  const defaults = ref({ ...DEFAULTS })                    // 公共默认（顶栏显示/改）
  const last = ref(loadLast())                             // 上次确认值（SelectBackend 回填用）

  const isComplete = computed(() => session.value !== null
    && DIM_KEYS.every(k => session.value[k] && ALL_VALUES.has(session.value[k])))

  function setSession(dim, val) {
    if (!ALL_VALUES.has(val)) return
    session.value = { ...(session.value || DEFAULTS), [dim]: val }
    try { localStorage.setItem(SESSION_KEY, JSON.stringify(session.value)) } catch (e) {}
  }
  function confirmSession(partial) {                       // 守卫"确认进入"：一次写全 4 维
    session.value = { dining: partial.dining, crowd: partial.crowd, graph: partial.graph, ad: partial.ad }
    try {
      localStorage.setItem(SESSION_KEY, JSON.stringify(session.value))
      // 同步写 last key 供下次 SelectBackend 回填
      localStorage.setItem(LAST_KEY, JSON.stringify(session.value))
    } catch (e) {}
    last.value = { ...session.value }
  }
  function resetSession() {                                // 登出/重选 —— 只清 session，不清 last
    session.value = null
    try { localStorage.removeItem(SESSION_KEY) } catch (e) {}
  }
  async function loadDefaults() {                          // 从后端拉公共默认
    try {
      const [d, c] = await Promise.all([
        request.get('/admin/storage-default'),                                        // dining-api 公共
        request.get('/admin/storage-default', { baseURL: '/crowd-api' }),             // crowd-api 公共
      ])
      defaults.value = {
        dining: d.data?.data?.dining || DEFAULTS.dining,
        crowd:  c.data?.data?.crowd  || DEFAULTS.crowd,
        graph:  c.data?.data?.graph  || DEFAULTS.graph,
        ad:     c.data?.data?.ad     || DEFAULTS.ad,
      }
    } catch (e) {
      /* 拉失败用内置默认 */
    }
  }
  async function setDefault(dim, val) {                    // 顶栏改公共默认
    const isDining = dim === 'dining'
    try {
      await request.post('/admin/storage-default',
        { [dim]: val }, { baseURL: isDining ? undefined : '/crowd-api' })
      defaults.value = { ...defaults.value, [dim]: val }
    } catch (e) { throw e }
  }

  return {
    session, defaults, last, isComplete,
    setSession, confirmSession, resetSession, loadDefaults, setDefault,
    DIM_OPTIONS,
  }
})
