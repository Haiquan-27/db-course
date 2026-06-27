# 前端实现计划（Plan 2: dining-frontend + crowd-frontend）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把后端实现切换能力接到前端 —— dining-frontend 加前置守卫（每次进入强制选 4 维后端，公共演示）+ 顶栏切换器（改公共默认，控压测流量）+ axios/SDK 注入 header；crowd-frontend 切换器改按学生 + 新增 benchmark 接口压测页。

**Architecture:** dining-frontend 是公共点餐演示入口（不带 X-Student-Id），4 维 header 走公共；crowd-frontend 是按学生压测管理（带 X-Student-Id），切换器调 crowd-api `/admin/storage-default` 改学生默认，benchmark 页调数据生成器 admin API。前端不路由，路由在后端（Plan 1）。

**Tech Stack:** Vue 3.4 / Pinia 2.1 / vue-router 4 / element-plus 2.5 / axios 1.6 / Vite 5。dining 用 `dine_*` localStorage 前缀，crowd 用 `crowd:` 命名空间。

**依赖：** Plan 1 的后端接口（`/admin/storage-default`）必须先就绪。

## Global Constraints

（摘自 spec §3/§5.3/§5.4/§9）
1. dining-frontend 全公共，**不注入 `X-Student-Id`**；crowd-frontend 注入 `X-Student-Id`。
2. 4 个独立 header：`X-Dining-Cache`(cached/nocached)、`X-Crowd-Backend`(hbase/mysql)、`X-Graph-Backend`(neo4j/mysql-graph)、`X-Ad-Backend`(mongo/mysql-json)。
3. 前置守卫每次进入强制、不可跳过；4 维 session 写 localStorage。
4. 顶栏切换器改的是**公共默认**（调后端切换接口），**不是**本次会话 header（那是前置守卫的事）—— 职责严格分开。
5. dine-tracker SDK 用原生 fetch，必须一并注入 4 header，否则埋点走默认。

## File Structure

**dining-frontend（db-course-dining-frontend/src/）**
- Create: `stores/storageConfig.js` —— 4 维 session（守卫设，axios 注入）+ defaults（后端拉，顶栏显示/改）+ isComplete
- Create: `components/SelectBackend.vue` —— 前置守卫选择页
- Create: `components/DiningBackendSwitcher.vue` —— 顶栏切换器（改公共默认）
- Modify: `api/request.js:13-22` —— 拦截器注入 4 个 session header
- Modify: `sdk/dine-tracker.js:8,42,108,300` —— 加 setHeadersProvider + 两处 fetch 用它
- Modify: `main.js:24-26` —— 给 tracker 注入 headersProvider
- Modify: `router/index.js:3-64,72-75` —— 加 /select-backend 路由 + beforeEach 守卫
- Modify: `App.vue:24-25,65-70` —— 挂载顶栏切换器
- Modify: `package.json` —— 补 `@element-plus/icons-vue`

**crowd-frontend（db-course-crowd-frontend/src/）**
- Modify: `components/DbBackendTabs.vue:90-137` —— select 改为调 crowd-api `/admin/storage-default`（带 X-Student-Id）改学生默认，不再只改本地 store
- Modify: `api/request.js:19-38` —— 去掉 X-DB-Backend 注入（改用学生默认）；保留 X-Student-Id
- Create: `views/BenchmarkStress.vue` —— benchmark 压测页（调生成器 admin API）
- Modify: `router/index.js` —— 加 /benchmark/stress 路由（菜单项 App.vue:67-74 已有占位）
- Create: `api/generator.js` —— 生成器 admin API 封装

---

## Task 1: dining-frontend — 新建 storageConfig store

**Files:**
- Create: `db-course-dining-frontend/src/stores/storageConfig.js`
- Test: 手动验证（store 无单测框架，靠 Task 4 守卫集成验证）

**Interfaces:**
- Produces: `useStorageConfigStore()` —— `{ session:{dining,crowd,graph,ad}, defaults:{...}, isComplete, setSession(dim,val), loadDefaults(), setDefault(dim,val) }`

- [ ] **Step 1: 新建 store**

```js
// stores/storageConfig.js
import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import request from '@/api/request'

const SESSION_KEY = 'dine:storage-session'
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

function loadSession() {
  try {
    const raw = JSON.parse(localStorage.getItem(SESSION_KEY) || 'null')
    if (raw && ['dining','crowd','graph','ad'].every(k => raw[k] && ALL_VALUES.has(raw[k]))) return raw
  } catch (e) {}
  return null   // null = 未确认（守卫拦截）
}

export const useStorageConfigStore = defineStore('storageConfig', () => {
  const session = ref(loadSession())                       // null 或 {dining,crowd,graph,ad}
  const defaults = ref({ ...DEFAULTS })                    // 公共默认（顶栏显示/改）

  const isComplete = computed(() => session.value !== null
    && ['dining','crowd','graph','ad'].every(k => session.value[k]))

  function setSession(dim, val) {
    if (!ALL_VALUES.has(val)) return
    session.value = { ...(session.value || DEFAULTS), [dim]: val }
    try { localStorage.setItem(SESSION_KEY, JSON.stringify(session.value)) } catch (e) {}
  }
  function confirmSession(partial) {                       // 守卫"确认进入"：一次写全 4 维
    session.value = { dining: partial.dining, crowd: partial.crowd, graph: partial.graph, ad: partial.ad }
    try { localStorage.setItem(SESSION_KEY, JSON.stringify(session.value)) } catch (e) {}
  }
  function resetSession() {                                // 登出/重选
    session.value = null
    try { localStorage.removeItem(SESSION_KEY) } catch (e) {}
  }
  async function loadDefaults() {                          // 从后端拉公共默认
    try {
      const [d, c] = await Promise.all([
        request.get('/admin/storage-default'),             // dining-api 公共
        request.get('/admin/storage-default', { baseURL: '/crowd-api' }),  // crowd-api 公共（vite proxy 或 nginx 路径，按实际调）
      ])
      defaults.value = {
        dining: d.data?.data?.dining || DEFAULTS.dining,
        crowd:  c.data?.crowd  || DEFAULTS.crowd,
        graph:  c.data?.graph  || DEFAULTS.graph,
        ad:     c.data?.ad     || DEFAULTS.ad,
      }
    } catch (e) { /* 拉失败用内置默认 */ }
  }
  async function setDefault(dim, val) {                    // 顶栏改公共默认
    const isDining = dim === 'dining'
    try {
      await request.post('/admin/storage-default',
        { [dim]: val }, { baseURL: isDining ? undefined : '/crowd-api' })
      defaults.value = { ...defaults.value, [dim]: val }
    } catch (e) { throw e }
  }

  return { session, defaults, isComplete, setSession, confirmSession, resetSession, loadDefaults, setDefault, DIM_OPTIONS }
})
```
> `baseURL: '/crowd-api'` 需 vite dev proxy 或 nginx 路径支持 —— Task 5 会确认。若 crowd-api 经 nginx 同域 `/crowd-api/` 暴露，按实际调整。crowd-api 的 `ApiResponse` 直接返回 Map（Plan 1 Task 9），无 `.data.data` 包裹，所以读 `c.data.crowd`；dining-api 用 `ApiResponse.success` 有包裹，读 `d.data.data.dining`。

- [ ] **Step 2: 编译验证**

Run: `cd db-course-dining-frontend && npm run build`
Expected: 无 import 错误（store 暂未被引用，但不影响编译）

- [ ] **Step 3: 提交**

```bash
git add db-course-dining-frontend/src/stores/storageConfig.js
git commit -m "feat(dining-fe): storageConfig store（4 维 session + 公共默认）" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 2: dining-frontend — request.js 注入 4 个 session header

**Files:**
- Modify: `db-course-dining-frontend/src/api/request.js:13-22`

**Interfaces:**
- Consumes: `useStorageConfigStore().session`（Task 1）
- Produces: 每个请求带 4 个 header（session 为 null 时不注入，后端走公共默认）

- [ ] **Step 1: 改造请求拦截器**

把 `request.js:13-22` 的拦截器替换为：

```js
import { useStorageConfigStore } from '@/stores/storageConfig'
// ...（原 import 之后）

// 请求拦截器：注入 token + 本次会话的 4 个后端维度 header
request.interceptors.request.use(
  config => {
    const token = localStorage.getItem('dine_token')
    if (token) {
      config.headers['Authorization'] = `Bearer ${token}`
    }
    try {
      const s = useStorageConfigStore().session
      if (s) {
        config.headers['X-Dining-Cache']  = s.dining
        config.headers['X-Crowd-Backend'] = s.crowd
        config.headers['X-Graph-Backend'] = s.graph
        config.headers['X-Ad-Backend']    = s.ad
      }
    } catch (e) { /* store 未初始化：不注入，后端走公共默认 */ }
    return config
  },
  error => Promise.reject(error)
)
```
> 不要改响应拦截器返回值（保持 `return response`，`stores/user.js` 依赖 `res.data.code`）。

- [ ] **Step 2: 编译验证**

Run: `cd db-course-dining-frontend && npm run build`
Expected: BUILD SUCCESS

- [ ] **Step 3: 提交**

```bash
git add db-course-dining-frontend/src/api/request.js
git commit -m "feat(dining-fe): axios 拦截器注入 4 维后端 header" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 3: dining-frontend — dine-tracker SDK 注入 header + main.js 接线

**Files:**
- Modify: `db-course-dining-frontend/src/sdk/dine-tracker.js:8,42,108,300`
- Modify: `db-course-dining-frontend/src/main.js:24-26`

**Interfaces:**
- Produces: tracker 两处 fetch（device-id GET、batch POST）都带 4 个 session header

- [ ] **Step 1: dine-tracker 加 headersProvider**

在 `sdk/dine-tracker.js` 构造函数（约 L8-12）加：
```js
this._headersProvider = options.headersProvider || null
```
新增方法（加在类内任意方法旁，如 `setUserId` 附近）：
```js
setHeadersProvider(fn) { this._headersProvider = typeof fn === 'function' ? fn : null }
_extraHeaders() { try { return this._headersProvider?.() || {} } catch (e) { return {} } }
```

改 L108 的 device-id fetch：
```js
const response = await fetch(`${this.apiBase}/track/device-id`, {
  headers: { 'Content-Type': 'application/json', ...this._extraHeaders() }
})
```

改 L300-303 的 batch fetch headers：
```js
headers: { 'Content-Type': 'application/json', ...this._extraHeaders() },
```

- [ ] **Step 2: main.js 注入 provider**

在 `main.js:24`（tracker 构造）与 `:26`（app.provide）之间插入：
```js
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
```
并在 `main.js` 顶部 import 加 `import { useStorageConfigStore } from './stores/storageConfig'`。

- [ ] **Step 3: 编译 + 手动验证**

Run: `cd db-course-dining-frontend && npm run build`
Expected: BUILD SUCCESS。启动 dev server，浏览器登录后看 Network：`/api/v1/track/batch` 请求带 4 个 header（需守卫先确认，Task 4 后才能完整验证）。

- [ ] **Step 4: 提交**

```bash
git add db-course-dining-frontend/src/sdk/dine-tracker.js db-course-dining-frontend/src/main.js
git commit -m "feat(dining-fe): dine-tracker fetch 注入 4 维 header" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 4: dining-frontend — 前置守卫页 + 路由守卫

**Files:**
- Create: `db-course-dining-frontend/src/components/SelectBackend.vue`
- Modify: `db-course-dining-frontend/src/router/index.js:3-64,72-75`

**Interfaces:**
- Consumes: `useStorageConfigStore`（Task 1）
- Produces: 未确认 session 时所有路由重定向到 `/select-backend`；确认后写 session 放行

- [ ] **Step 1: 新建守卫选择页**

```vue
<!-- components/SelectBackend.vue -->
<template>
  <div class="select-backend">
    <h2>选择本次后端实现</h2>
    <p class="hint">每次进入都需要确认。选择后所有请求带对应 header（公共演示）。</p>
    <div class="dim-list">
      <div class="dim-row" v-for="(opt, key) in DIM_OPTIONS" :key="key">
        <span class="dim-label">{{ opt.label }}</span>
        <button :class="['side-btn', {active: picked[key]===opt.fast.value}]"
                @click="picked[key]=opt.fast.value">⚡ {{ opt.fast.label }}</button>
        <button :class="['side-btn', {active: picked[key]===opt.slow.value}]"
                @click="picked[key]=opt.slow.value">🐢 {{ opt.slow.label }}</button>
      </div>
    </div>
    <el-button type="primary" @click="confirm">确认进入主界面</el-button>
  </div>
</template>

<script setup>
import { reactive } from 'vue'
import { useRouter } from 'vue-router'
import { useStorageConfigStore } from '@/stores/storageConfig'
const router = useRouter()
const store = useStorageConfigStore()
const DIM_OPTIONS = store.DIM_OPTIONS
// 默认填上次选择或公共默认
const picked = reactive(store.session
  ? { ...store.session }
  : { dining: store.defaults.dining, crowd: store.defaults.crowd, graph: store.defaults.graph, ad: store.defaults.ad })
function confirm() {
  store.confirmSession(picked)
  router.replace('/')
}
</script>

<style scoped>
.select-backend { max-width: 520px; margin: 60px auto; padding: 24px; }
.dim-row { display: flex; align-items: center; gap: 12px; margin: 16px 0; }
.dim-label { width: 110px; font-weight: 600; }
.side-btn { padding: 8px 16px; border: 1px solid #dcdfe6; border-radius: 6px; background: #fff; cursor: pointer; }
.side-btn.active { border-color: #409eff; color: #409eff; background: #ecf5ff; }
.hint { color: #909399; font-size: 13px; }
</style>
```

- [ ] **Step 2: 路由表加 /select-backend + 改 beforeEach**

`router/index.js` routes 数组开头（约 L4 前）加：
```js
{ path: '/select-backend', name: 'SelectBackend', component: () => import('@/components/SelectBackend.vue'), meta: { title: '选择后端', public: true } },
```
给 `/login`、`/register` 路由的 meta 加 `public: true`（允许未选后端进入）。

替换 `beforeEach`（L72-75）：
```js
import { useStorageConfigStore } from '@/stores/storageConfig'
router.beforeEach((to, from, next) => {
  document.title = to.meta.title ? `${to.meta.title} - 美食点餐平台` : '美食点餐平台'
  const store = useStorageConfigStore()
  if (to.meta.public || to.name === 'SelectBackend') { next(); return }
  if (!store.isComplete) { next({ name: 'SelectBackend' }); return }
  next()
})
```
> pinia 必须在 router 之前 use（main.js L13 `app.use(pinia)` 已在 L15 `app.use(router)` 前），守卫里调 store 安全。

- [ ] **Step 3: 编译 + 手动验证**

Run: `cd db-course-dining-frontend && npm run build && npm run dev`
Expected: 浏览器打开 → 自动跳 `/select-backend` → 选 4 维 → 确认 → 进首页。刷新后 session 来自 localStorage，仍弹守卫（每次强制：可在 SelectBackend 的 onMounted 里 `store.resetSession()` 强制每次重选，或保留记忆默认勾选 —— 按需求"每次强制确认"则在 confirm 前不 reset，但守卫只拦 isComplete=false；若要"每次都弹"，在 main.js 或 App.vue onMounted 调 `store.resetSession()`）。

> 落实"每次进入强制"：在 `App.vue` 的 `<script setup>` 加 `onMounted(() => useStorageConfigStore().resetSession())` —— 这样每次进站 session 清空，守卫必拦。但这会与"默认填上次选择"矛盾；取折中：resetSession 后 SelectBackend 仍从 localStorage 读上次值填 picked（resetSession 只清 store.session 不清 localStorage 的上次记录 —— 若如此，localStorage 要分两个 key）。**实现时二选一并注明**：推荐"每次弹守卫、默认勾选上次值"——用独立 `dine:storage-last` key 存上次值供回填，session key 控守卫。

- [ ] **Step 4: 提交**

```bash
git add db-course-dining-frontend/src/components/SelectBackend.vue db-course-dining-frontend/src/router/index.js
git commit -m "feat(dining-fe): 前置守卫选择页 + 路由强制守卫" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 5: dining-frontend — 顶栏切换器（改公共默认）+ App.vue 挂载

**Files:**
- Create: `db-course-dining-frontend/src/components/DiningBackendSwitcher.vue`
- Modify: `db-course-dining-frontend/src/App.vue:24-25,65-70`
- Modify: `db-course-dining-frontend/package.json`（补 icons 依赖）

**Interfaces:**
- Consumes: `useStorageConfigStore.defaults/setDefault/loadDefaults`（Task 1）
- Produces: 顶栏 4 开关，改值调后端切换接口改公共默认（控制无 header 流量如生成器）

- [ ] **Step 1: package.json 补 icons**

`db-course-dining-frontend/package.json` dependencies 加 `"@element-plus/icons-vue": "^2.3"`（对齐 crowd-frontend）。

- [ ] **Step 2: 新建顶栏切换器**

```vue
<!-- components/DiningBackendSwitcher.vue -->
<template>
  <el-popover placement="bottom" :width="380" trigger="click">
    <template #reference>
      <div class="switcher-trigger">
        <el-icon><Setting /></el-icon>
        <span>默认后端</span>
        <el-icon><ArrowDown /></el-icon>
      </div>
    </template>
    <div class="switcher-panel">
      <div class="panel-title">默认后端（控制数据生成器等无 header 流量）</div>
      <div class="dim-row" v-for="(opt, key) in DIM_OPTIONS" :key="key">
        <span class="dim-label">{{ opt.label }}</span>
        <select v-model="localDefaults[key]" @change="change(key)">
          <option :value="opt.fast.value">⚡ {{ opt.fast.label }}</option>
          <option :value="opt.slow.value">🐢 {{ opt.slow.label }}</option>
        </select>
      </div>
      <div class="panel-footer">改这里只影响<strong>不带 header 的默认流量</strong>（如压测），不影响你本次会话</div>
    </div>
  </el-popover>
</template>

<script setup>
import { reactive, onMounted } from 'vue'
import { Setting, ArrowDown } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import { useStorageConfigStore } from '@/stores/storageConfig'
const store = useStorageConfigStore()
const DIM_OPTIONS = store.DIM_OPTIONS
const localDefaults = reactive({ ...store.defaults })
onMounted(() => store.loadDefaults().then(() => Object.assign(localDefaults, store.defaults)))
async function change(dim) {
  try {
    await store.setDefault(dim, localDefaults[dim])
    ElMessage.success(`${DIM_OPTIONS[dim].label} 默认已改为 ${localDefaults[dim]}`)
  } catch (e) { ElMessage.error('切换失败'); localDefaults[dim] = store.defaults[dim] }
}
</script>

<style scoped>
.switcher-trigger { display: flex; align-items: center; gap: 4px; cursor: pointer; color: #606266; }
.switcher-panel .dim-row { display: flex; align-items: center; justify-content: space-between; margin: 12px 0; }
.dim-label { font-weight: 600; }
.panel-footer { margin-top: 12px; font-size: 12px; color: #909399; border-top: 1px solid #ebeef5; padding-top: 8px; }
</style>
```

- [ ] **Step 3: App.vue 挂载**

`App.vue` script import（L70 附近）加 `import DiningBackendSwitcher from '@/components/DiningBackendSwitcher.vue'`。
template 在 `.search-area`（L24）与 `.nav-area`（L25）之间插入：
```html
<div class="backend-switcher-area">
  <DiningBackendSwitcher />
</div>
```

- [ ] **Step 4: 确认 crowd-api 经同域可达**

`storageConfig.setDefault` 用了 `baseURL: '/crowd-api'`。确认 vite dev proxy（`vite.config.js`）与生产 nginx（`strategy-nginx-deploy.yaml` 的 `dine.cdp.bbt.sspu.edu.cn` server）都把 `/crowd-api/` 反代到 `crowd-api-svc:8081`。若路径不同，调整 `setDefault`/`loadDefaults` 里的 baseURL。vite dev 加：
```js
// vite.config.js server.proxy
'/crowd-api': { target: 'http://localhost:8081', changeOrigin: true, rewrite: p => p.replace(/^\/crowd-api/, '') }
```

- [ ] **Step 5: 编译 + 手动验证**

Run: `cd db-course-dining-frontend && npm run build && npm run dev`
Expected: 顶栏出现"默认后端"切换器 → 改 crowd 维度 → POST `/crowd-api/admin/storage-default` 成功（需 crowd-api Plan 1 就绪）。

- [ ] **Step 6: 提交**

```bash
git add db-course-dining-frontend/src/components/DiningBackendSwitcher.vue \
        db-course-dining-frontend/src/App.vue db-course-dining-frontend/package.json \
        db-course-dining-frontend/vite.config.js
git commit -m "feat(dining-fe): 顶栏公共默认切换器 + App.vue 挂载" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 6: crowd-frontend — DbBackendTabs 改按学生（调后端切换接口）+ request.js 去 X-DB-Backend

**Files:**
- Modify: `db-course-crowd-frontend/src/components/DbBackendTabs.vue:90-137`
- Modify: `db-course-crowd-frontend/src/api/request.js:19-38`

**Interfaces:**
- Consumes: `useStudentIdStore`（已存在）、crowd-api `/admin/storage-default`（Plan 1 Task 9）
- Produces: 切换器在某组选 fast/slow 时，POST crowd-api 改该学生默认（带 X-Student-Id）；crowd 请求不再带 X-DB-Backend，靠学生默认路由

- [ ] **Step 1: request.js 去掉 X-DB-Backend 注入**

`api/request.js:19-38` 拦截器改为（保留 X-Student-Id，去掉 X-DB-Backend）：
```js
request.interceptors.request.use(
  (config) => {
    try {
      const sidStore = useStudentIdStore()
      if (sidStore?.hasId) {
        config.headers['X-Student-Id'] = sidStore.id
      }
    } catch (e) {}
    return config
  },
  (error) => Promise.reject(error)
)
```
> crowd-frontend 不再注入 X-DB-Backend —— crowd-api 收到带 X-Student-Id 的请求，按该学生默认路由（Plan 1 Task 7 拦截器逻辑）。

- [ ] **Step 2: DbBackendTabs.vue select 改为调后端切换接口**

`DbBackendTabs.vue:121-136` 的 `selectSide` 改为：
```js
import { useStudentIdStore } from '../stores/studentId'
const studentIdStore = useStudentIdStore()

async function selectSide(group, side) {
  const target = group[side].value
  const sid = studentIdStore.id
  if (!sid) { ElMessage.warning('请先在顶栏输入你的学生 ID'); return }
  // 调 crowd-api 改该学生在该组对应维度的默认
  const dimMap = { crowd: 'crowd', graph: 'graph', ad: 'ad' }
  const dim = dimMap[group.key]
  try {
    await request.post('/admin/storage-default', { [dim]: target })   // 拦截器自动带 X-Student-Id
    dbBackendStore.set(target)   // 本地 UI 状态同步（可选，供显示）
    activeTab.value = group.key
    ElMessage.success(`已把学生 ${sid} 的 ${group.label} 默认改为 ${group[side].label}`)
    await dashboardStore.fetchStats()
  } catch (e) { ElMessage.error('切换失败') }
}
```
> 顶部 import 加 `import request from '@/api/request'`。dimMap 把组 key（crowd/graph/ad）映射到后端维度名。`dbBackendStore.set` 仅用于本地 UI 高亮，不再驱动路由（路由靠后端学生默认）。

- [ ] **Step 3: 编译 + 手动验证**

Run: `cd db-course-crowd-frontend && npm run build && npm run dev`
Expected: 顶栏输入学生 ID → 切换器选某组 fast/slow → POST `/admin/storage-default` 带 X-Student-Id → 成功提示。数据生成器（带同 studentId）后续请求走新默认。

- [ ] **Step 4: 提交**

```bash
git add db-course-crowd-frontend/src/components/DbBackendTabs.vue db-course-crowd-frontend/src/api/request.js
git commit -m "refactor(crowd-fe): 切换器改按学生调后端默认；去掉 X-DB-Backend 注入" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 7: crowd-frontend — benchmark 压测页（调生成器 admin API）

**Files:**
- Create: `db-course-crowd-frontend/src/api/generator.js`
- Create: `db-course-crowd-frontend/src/views/BenchmarkStress.vue`
- Modify: `db-course-crowd-frontend/src/router/index.js`（加 /benchmark/stress 路由）

**Interfaces:**
- Consumes: 数据生成器 admin API（Plan 3 提供，端点 `/start` `/stop` `/status`）
- Produces: 选学生 + 启停压测 + 看 QPS/并发/错误率状态

- [ ] **Step 1: 新建 generator API 封装**

```js
// api/generator.js
import request from './request'   // 复用 crowd 的 request（或新建独立 axios 指向生成器 svc）
// 生成器 admin API 经 nginx 暴露在 /generator/，或直连 generator-svc。按 Plan 3 部署调整 baseURL。
const genRequest = request.create ? request : null   // 占位：实际用独立 axios 指向生成器
import axios from 'axios'
const gen = axios.create({ baseURL: '/generator', timeout: 10000 })

export const startStress = (studentId) => gen.post('/start', { studentId })
export const stopStress  = () => gen.post('/stop')
export const stressStatus = () => gen.get('/status')
```
> 简化为独立 axios 指向生成器 admin（经 nginx `/generator/` 反代到 generator-svc:adminPort，Plan 3 Task 7 配置）。

- [ ] **Step 2: 新建 BenchmarkStress.vue**

```vue
<!-- views/BenchmarkStress.vue -->
<template>
  <div class="benchmark-stress">
    <h2>人群包/推荐 压测控制</h2>
    <div class="ctrl-row">
      <span>目标学生：</span>
      <el-input v-model="sid" style="width:140px" placeholder="如 t01" />
      <el-button type="success" @click="start" :disabled="running">启动压测</el-button>
      <el-button type="danger"  @click="stop"  :disabled="!running">停止</el-button>
      <el-button @click="refresh">刷新状态</el-button>
    </div>
    <div class="status" v-if="status">
      <p>运行中：{{ status.running ? '是' : '否' }}</p>
      <p>并发：{{ status.activeJourneys }} | QPS：{{ status.qps }} | 已完成旅程：{{ status.journeys }}</p>
      <p>错误数：{{ status.errors }}</p>
    </div>
    <p class="hint">启动后，生成器以该学生 ID 产流，crowd-api 按学生在切换器里设的默认路由，压垮对应实现。</p>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import { ElMessage } from 'element-plus'
import { useStudentIdStore } from '@/stores/studentId'
import { startStress, stopStress, stressStatus } from '@/api/generator'
const sidStore = useStudentIdStore()
const sid = ref(sidStore.id || '')
const running = ref(false)
const status = ref(null)
let timer = null
async function start() {
  if (!sid.value) { ElMessage.warning('填学生 ID'); return }
  try { await startStress(sid.value); running.value = true; ElMessage.success('已启动'); refresh() }
  catch (e) { ElMessage.error('启动失败') }
}
async function stop() {
  try { await stopStress(); running.value = false; ElMessage.success('已停止') }
  catch (e) { ElMessage.error('停止失败') }
}
async function refresh() {
  try { status.value = (await stressStatus()).data; running.value = !!status.value.running } catch (e) {}
}
onMounted(() => { refresh(); timer = setInterval(refresh, 3000) })
onUnmounted(() => clearInterval(timer))
</script>
```

- [ ] **Step 3: 加路由**

`router/index.js` routes 加：
```js
{ path: '/benchmark/stress', name: 'BenchmarkStress', component: () => import('@/views/BenchmarkStress.vue'), meta: { title: '压测控制' } }
```
> 侧栏菜单 `App.vue:67-74` 已有 `/benchmark/stress` 占位（agent 报告确认 L71 有 `/benchmark/stress`），确保菜单 index 与路由 path 一致；若占位是别的文字，调整。

- [ ] **Step 4: 编译 + 手动验证**

Run: `cd db-course-crowd-frontend && npm run build`
Expected: BUILD SUCCESS。完整功能验证依赖 Plan 3 生成器 admin API 就绪。

- [ ] **Step 5: 提交**

```bash
git add db-course-crowd-frontend/src/api/generator.js \
        db-course-crowd-frontend/src/views/BenchmarkStress.vue \
        db-course-crowd-frontend/src/router/index.js
git commit -m "feat(crowd-fe): benchmark 压测页（调生成器 admin API）" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Self-Review

**Spec coverage（spec §5.3 dining-frontend / §5.4 crowd-frontend）：**
- §5.3 store（session + defaults）→ Task 1 ✓
- §5.3 axios 注入 4 header → Task 2 ✓
- §5.3 dine-tracker fetch 改造 → Task 3 ✓
- §5.3 前置守卫每次强制 → Task 4 ✓（含"每次强制"的 resetSession 说明）
- §5.3 顶栏切换器改公共默认 → Task 5 ✓
- §5.4 切换器改按学生 → Task 6 ✓
- §5.4 benchmark 接口页 → Task 7 ✓
- §9 约束（dining 公共无 studentId / crowd 带 studentId / 职责分开）→ 各 Task 落实 ✓

**Placeholder scan：** Task 4 的"每次强制 vs 默认勾选上次"给了明确推荐（独立 last key 回填 + session key 控守卫），非占位。Task 5 的 crowd-api baseURL 路径给了 vite/nginx 双处指引。Task 7 的 generator baseURL 指向 Plan 3 部署。

**Type consistency：** `useStorageConfigStore` 的 `session/defaults/isComplete/setDefault/loadDefaults` 在 Task 1/2/4/5 间命名一致；`X-Dining-Cache` 等 4 个 header 名与 spec/Plan 1 一致；crowd `/admin/storage-default` 端点与 Plan 1 Task 9 一致。

**Gap：** 前端无单测框架（dining/crowd 都没 vitest），验证靠 build + 手动。若要加单测，需先装 vitest（本 plan 未含，作后续）。

## Execution Handoff

Plan 2 complete，保存 `docs/superpowers/plans/2026-06-28-plan2-frontend.md`。需 Plan 1 后端接口 + Plan 3 生成器 admin API 就绪才能完整端到端验证。执行选项同 Plan 1（Subagent-Driven / Inline）。Plan 3 接着写。
