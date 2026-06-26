import { defineStore } from 'pinia'
import { ref, computed } from 'vue'

/**
 * 数据库后端选择器 (教学入口)
 *
 * 在前端选中一个存储后端 (hbase / mysql / neo4j / mongo / mysql-graph / mysql-json)，
 * 通过 axios 请求拦截器在每个请求上注入 `X-DB-Backend` header，
 * 由 nginx-strategy 按该 header 路由到对应 crowd-api 实例
 * (每个实例在启动时激活一个 Spring @Profile，运行时不可切换)。
 *
 * 默认 'hbase'，选择持久化到 localStorage。
 *
 * 按 3 组对比组织 (DB_COMPARE_GROUPS)，每组含 fast/slow 两个实现，
 * 用于教学时直观对比不同存储的查询性能差异。
 */

// 所有可能的后端值 (含 mysql-graph / mysql-json)
export const DB_BACKENDS = [
  { value: 'hbase', label: 'HBase', desc: '列式存储，适合人群包标签宽表' },
  { value: 'mysql', label: 'MySQL', desc: '关系型数据库，行存基准对照' },
  { value: 'neo4j', label: 'Neo4j', desc: '图数据库，社交关系 / N 度扩展' },
  { value: 'mongo', label: 'MongoDB', desc: '文档型存储，广告创意 JSON 读' },
  { value: 'mysql-graph', label: 'MySQL-Graph', desc: '关系型递归 CTE 模拟图遍历' },
  { value: 'mysql-json', label: 'MySQL-JSON', desc: '关系型 JSON_EXTRACT 解析创意' }
]

/**
 * 3 组对比：每组对比"快"专用存储 vs "慢"通用 MySQL 实现。
 *  - key: 组标识 (crowd / graph / ad)
 *  - label: 组显示名
 *  - fast: 快的实现 (专用存储)
 *  - slow: 慢的实现 (MySQL 兜底)
 */
export const DB_COMPARE_GROUPS = [
  {
    key: 'crowd',
    label: '人群包查询',
    fast: { value: 'hbase', label: 'HBase', desc: '列存扫描，按 rowkey 前缀聚合' },
    slow: { value: 'mysql', label: 'MySQL', desc: '全表分页 LIMIT/OFFSET' }
  },
  {
    key: 'graph',
    label: '图扩展',
    fast: { value: 'neo4j', label: 'Neo4j', desc: '原生 MATCH 路径扩展' },
    slow: { value: 'mysql-graph', label: 'MySQL-Graph', desc: '递归 CTE 模拟 N 度' }
  },
  {
    key: 'ad',
    label: '广告创意',
    fast: { value: 'mongo', label: 'MongoDB', desc: '整文档读，schema-free' },
    slow: { value: 'mysql-json', label: 'MySQL-JSON', desc: 'JSON_EXTRACT 字段' }
  }
]

// 所有合法后端值 (set 化便于 includes 查找)
const ALL_VALUES = DB_BACKENDS.map(b => b.value)

// 后端值 → 所属组的 key (用于根据 backend 反查 activeGroup)
const VALUE_TO_GROUP = {}
for (const g of DB_COMPARE_GROUPS) {
  VALUE_TO_GROUP[g.fast.value] = g.key
  VALUE_TO_GROUP[g.slow.value] = g.key
}

const STORAGE_KEY = 'crowd:db-backend'
const DEFAULT_BACKEND = 'hbase'
const DEFAULT_GROUP = 'crowd'

function loadFromStorage() {
  try {
    const v = localStorage.getItem(STORAGE_KEY)
    if (v && ALL_VALUES.includes(v)) return v
  } catch (e) {
    // localStorage 可能不可用 (隐私模式)，忽略
  }
  return DEFAULT_BACKEND
}

export const useDbBackendStore = defineStore('dbBackend', () => {
  const backend = ref(loadFromStorage())
  // 当前激活的对比组 (crowd / graph / ad)，根据 backend 自动派生
  const activeGroup = ref(VALUE_TO_GROUP[backend.value] || DEFAULT_GROUP)

  const current = computed(() =>
    DB_BACKENDS.find(b => b.value === backend.value) || DB_BACKENDS[0]
  )

  // 当前组对象 (含 fast/slow)
  const currentGroup = computed(() =>
    DB_COMPARE_GROUPS.find(g => g.key === activeGroup.value) || DB_COMPARE_GROUPS[0]
  )

  // 当前 backend 在组里是 fast 还是 slow
  const currentSide = computed(() => {
    const g = currentGroup.value
    if (g.fast.value === backend.value) return 'fast'
    if (g.slow.value === backend.value) return 'slow'
    return null
  })

  function set(value) {
    if (!ALL_VALUES.includes(value)) {
      console.warn('[dbBackend] unknown backend:', value, 'fallback to', DEFAULT_BACKEND)
      value = DEFAULT_BACKEND
    }
    backend.value = value
    // 同步派生 activeGroup
    const groupKey = VALUE_TO_GROUP[value]
    if (groupKey) activeGroup.value = groupKey
    try {
      localStorage.setItem(STORAGE_KEY, value)
    } catch (e) {
      // ignore persistence errors
    }
  }

  // 切换激活组 (不改 backend；切组后 UI 会高亮该组的当前快/慢侧)
  // 如果新组里没有当前 backend，UI 会回退到展示该组的 fast 项 (但不自动改 backend，
  // 留给组件层按需决定是否一并 set 到 fast)
  function setActiveGroup(key) {
    if (!DB_COMPARE_GROUPS.some(g => g.key === key)) return
    activeGroup.value = key
  }

  return {
    backend,
    activeGroup,
    current,
    currentGroup,
    currentSide,
    set,
    setActiveGroup
  }
})
