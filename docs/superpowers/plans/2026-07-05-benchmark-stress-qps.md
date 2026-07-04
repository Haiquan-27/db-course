# 压测页加 QPS / 并发 / 时长 配置 — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让广告平台压测控制页（`BenchmarkStress.vue`）可配置目标 QPS、并发旅程数、压测时长（到点自动停止）。

**Architecture:** 后端生成器已支持 QPS（令牌桶）+ 并发（worker），前端只是没传参。新增能力只有「时长自动停止」。把时长逻辑抽成纯函数模块 `stress-timer.js`（可单测），`realtime-generator.js` 接入；`admin-server.js` 的 `/start` 透传 `concurrency` + `durationSec`；前端 `startStress` 带参 + UI 配置区。

**Tech Stack:** Node.js ESM + `node:test`（Node 18 内置，零依赖）/ Vue 3 + Element Plus。

## Global Constraints

- 生成器 ESM（`"type": "module"`），Node **>= 18**（用内置 `node:test`，不引入新依赖）。
- 默认值：`qps=20`、`concurrency=10`、`durationSec=60`（与生成器现有 fallback 一致，未传参时行为不变）。
- 范围：QPS 1–500、并发 1–100、时长 10–3600 秒。
- 时长语义：`durationSec <= 0` 或留空（`undefined`/`null`）= **不限**（跑到手动 `/stop`）。
- 「留空学生 ID = 压老师表」语义不得破坏——三参数与 `studentId` 正交。
- 测试策略：核心时长逻辑用 `node:test` 单测（Task 1）；接入/UI 用端到端 + 手动验证（Task 6）。

---

## File Structure

| 文件 | 责任 | 新建/改 |
|---|---|---|
| `scripts/data-generator/stress-timer.js` | 时长停止时刻/过期判定/剩余秒——纯函数 | NEW |
| `scripts/data-generator/stress-timer.test.js` | 上述纯函数的 `node:test` 单测 | NEW |
| `scripts/data-generator/realtime-generator.js` | 接入时长：`runLoop(durationSec)`、workerLoop 过期检查、`getStatus` 增 `remainingSec` | MODIFY |
| `scripts/data-generator/admin-server.js` | `/start` body 增 `concurrency` + `durationSec` 透传 | MODIFY |
| `scripts/data-generator/package.json` | 加 `test` script | MODIFY |
| `db-course-crowd-frontend/src/api/generator.js` | `startStress(studentId, opts)` 透传三参数 | MODIFY |
| `db-course-crowd-frontend/src/views/BenchmarkStress.vue` | 配置区 UI + 默认值 + 范围校验 + 状态区剩余时间 | MODIFY |

---

## Task 1: 时长纯函数模块 + 单测（TDD）

**Files:**
- Create: `scripts/data-generator/stress-timer.js`
- Create: `scripts/data-generator/stress-timer.test.js`
- Modify: `scripts/data-generator/package.json`

**Interfaces:**
- Produces: `computeStopAt(durationSec, now=Date.now()) -> number`（`0` 表示不限）；`isExpired(stopAt, now=Date.now()) -> boolean`；`remainingSec(stopAt, now=Date.now()) -> number|null`（`null` 表示不限）。

- [ ] **Step 1: 写失败测试** — 创建 `scripts/data-generator/stress-timer.test.js`：

```js
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { computeStopAt, isExpired, remainingSec } from './stress-timer.js'

test('computeStopAt: durationSec<=0 → 0（不限）', () => {
  assert.equal(computeStopAt(0, 1000), 0)
  assert.equal(computeStopAt(-5, 1000), 0)
  assert.equal(computeStopAt(undefined, 1000), 0)
})

test('computeStopAt: durationSec>0 → now + durationSec*1000', () => {
  assert.equal(computeStopAt(60, 1000), 61000)
  assert.equal(computeStopAt(1, 0), 1000)
})

test('isExpired: stopAt=0（不限）→ 永不过期', () => {
  assert.equal(isExpired(0, 99999), false)
})

test('isExpired: now<stopAt → 未过期；now>=stopAt → 过期', () => {
  assert.equal(isExpired(5000, 4999), false)
  assert.equal(isExpired(5000, 5000), true)
  assert.equal(isExpired(5000, 9999), true)
})

test('remainingSec: stopAt=0 → null（不限）', () => {
  assert.equal(remainingSec(0, 99999), null)
})

test('remainingSec: 未来 → 正秒数；过去 → 0（夹下界）', () => {
  assert.equal(remainingSec(61000, 1000), 60)
  assert.equal(remainingSec(1000, 2000), 0)
})
```

- [ ] **Step 2: 跑测试确认失败**

Run: `cd scripts/data-generator && node --test stress-timer.test.js`
Expected: FAIL — `Cannot find module './stress-timer.js'`

- [ ] **Step 3: 写最小实现** — 创建 `scripts/data-generator/stress-timer.js`：

```js
// stress-timer.js — 压测时长的停止时刻与过期判定（纯函数，无副作用，便于单测）。
//
// 语义：durationSec<=0 / undefined / null → 不限（stopAt=0，跑到手动 /stop）。
// 被 realtime-generator.js 的 runLoop / _workerLoop / getStatus 调用。

export function computeStopAt(durationSec, now = Date.now()) {
  return durationSec > 0 ? now + durationSec * 1000 : 0
}

export function isExpired(stopAt, now = Date.now()) {
  return stopAt > 0 && now >= stopAt
}

export function remainingSec(stopAt, now = Date.now()) {
  if (!stopAt) return null
  return Math.max(0, Math.round((stopAt - now) / 1000))
}
```

- [ ] **Step 4: 跑测试确认通过**

Run: `cd scripts/data-generator && node --test stress-timer.test.js`
Expected: PASS — 6 tests, 0 failures

- [ ] **Step 5: 给 package.json 加 test script**

Modify `scripts/data-generator/package.json`，在 `scripts` 对象里加一行（放在 `"validate"` 后）：

```json
    "validate": "node validate-data.js",
    "test": "node --test"
```

- [ ] **Step 6: 验证 test script**

Run: `cd scripts/data-generator && npm test`
Expected: PASS（发现并跑 `stress-timer.test.js`，6 tests pass）

- [ ] **Step 7: Commit**

```bash
git add scripts/data-generator/stress-timer.js scripts/data-generator/stress-timer.test.js scripts/data-generator/package.json
git commit -m "feat(generator): 时长纯函数 stress-timer + node:test 单测"
```

---

## Task 2: realtime-generator.js 接入时长

**Files:**
- Modify: `scripts/data-generator/realtime-generator.js`（顶部 import 区；构造器 `this._loopRunning=false` 行附近；`runLoop`；`_runLoopGuarded`；`_workerLoop` 循环头；`getStatus`）

**Interfaces:**
- Consumes: `computeStopAt` / `isExpired` / `remainingSec` from `./stress-timer.js`（Task 1）
- Produces: `runLoop(durationSec)` 接受可选时长；`getStatus()` 返回增字段 `remainingSec`

- [ ] **Step 1: 顶部 import** — 在 `realtime-generator.js` 现有 import 区末尾加：

```js
import { computeStopAt, isExpired, remainingSec } from './stress-timer.js'
```

- [ ] **Step 2: 构造器加 `stopAt` 字段** — 找到 `this._loopRunning = false;` 那一行（约 780 行），其后加：

```js
    this._loopRunning = false;   // 防止 runLoop 重入
    this.stopAt = 0;             // 0 = 不限时压测；>0 = 应停止的时刻（ms）
```

- [ ] **Step 3: `runLoop(durationSec)` 设 stopAt** — 替换现有 `runLoop`（约 826 行）：

```js
  /** Admin /start entrypoint (already prepared). Sets running + stopAt + kicks loop.
   *  durationSec<=0 / undefined → 不限（stopAt=0），跑到 /stop。 */
  async runLoop(durationSec) {
    this.running = true;
    this.stopAt = computeStopAt(durationSec);
    await this._runLoopGuarded();
  }
```

- [ ] **Step 4: `_runLoopGuarded` finally 过期则置 running=false** — 替换现有 `_runLoopGuarded`（约 832 行）的 `try/finally`：

```js
  /** Idempotent loop driver — re-entry safe via _loopRunning guard. */
  async _runLoopGuarded() {
    if (this._loopRunning) return;
    this._loopRunning = true;
    try {
      const workers = [];
      for (let i = 0; i < this.concurrency; i++) {
        workers.push(this._workerLoop(i));
      }
      await Promise.all(workers);
    } finally {
      this._loopRunning = false;
      if (isExpired(this.stopAt)) this.running = false;   // 时长到期：让 status 正确转非运行
    }
  }
```

- [ ] **Step 5: `_workerLoop` 循环条件加过期检查** — 把 `while (this.running)`（约 1023 行）改成：

```js
    while (this.running && !isExpired(this.stopAt)) {
```

- [ ] **Step 6: `getStatus` 增 `remainingSec`** — 在 `getStatus()` 返回对象里（约 853 行）加字段（放在 `studentId` 之后即可）：

```js
      studentId: this.studentId,
      remainingSec: remainingSec(this.stopAt),
```

- [ ] **Step 7: 复核（review checklist）**

逐条核对：
- import 行已加 ✓
- 构造器 `this.stopAt = 0` ✓
- `runLoop(durationSec)` 调 `computeStopAt` ✓
- `_runLoopGuarded` finally 调 `isExpired` ✓
- `_workerLoop` 条件含 `!isExpired(this.stopAt)` ✓
- `getStatus` 含 `remainingSec` ✓

（自动化端到端验证在 Task 6，因为它需要 admin server + DB。）

- [ ] **Step 8: Commit**

```bash
git add scripts/data-generator/realtime-generator.js
git commit -m "feat(generator): runLoop 接入时长（stopAt/过期检查/getStatus.remainingSec）"
```

---

## Task 3: admin-server.js `/start` 透传 concurrency + durationSec

**Files:**
- Modify: `scripts/data-generator/admin-server.js`（`app.post('/start', ...)` handler，约 17–36 行）

**Interfaces:**
- Consumes: `sim.runLoop(durationSec)`（Task 2）、`sim.concurrency`（既有）
- Produces: `POST /start` 接受 `{studentId?, qps?, concurrency?, durationSec?}`

- [ ] **Step 1: 扩展 `/start` handler** — 替换现有 `app.post('/start', ...)` 的 body 解析与赋值段（保持 `runLoop` 不 await、re-entry guard 注释不变）：

```js
  app.post('/start', async (req, res) => {
    try {
      const { studentId, qps, concurrency, durationSec } = req.body || {};
      // 显式传 studentId（含空串）才覆盖：空串 = 不归属任何学生 → 压测老师的
      // 无前缀表（crowd-api 走公共默认、dining-api 走固定库）。undefined 表示调用方
      // 未指定，保持原值。旧实现 `if (studentId)` 把空串当"不设"，会残留上一次的学生 ID。
      if (studentId !== undefined) sim.setStudentId(studentId);
      if (qps) sim.setQps(qps);
      if (concurrency) sim.concurrency = concurrency;
      // durationSec<=0 / undefined → 不限（runLoop 内 computeStopAt 返回 0）
      // Kick off the worker loop in the background — runLoop resolves only when
      // sim.running flips to false, so we must NOT await it here (would hang the
      // response until /stop). _runLoopGuarded's _loopRunning guard makes this
      // re-entrant safe.
      if (!sim.running) {
        sim.runLoop(durationSec).catch(e => console.error('[admin] runLoop error:', e.message));
      }
      res.json({ ok: true, status: sim.getStatus() });
    } catch (e) {
      res.status(500).json({ ok: false, error: e.message });
    }
  });
```

- [ ] **Step 2: 同步更新文件顶部端点契约注释** — 把 `admin-server.js` 第 7 行的契约注释改为：

```js
//   POST /start   {studentId?, qps?, concurrency?, durationSec?} -> ... + runLoop(durationSec)
```

- [ ] **Step 3: Commit**

```bash
git add scripts/data-generator/admin-server.js
git commit -m "feat(generator): admin /start 透传 concurrency + durationSec"
```

---

## Task 4: 前端 api/generator.js `startStress` 带参

**Files:**
- Modify: `db-course-crowd-frontend/src/api/generator.js`（`startStress` 一行，约 15 行）

**Interfaces:**
- Consumes: 无（仅 axios）
- Produces: `startStress(studentId, opts)`，opts = `{qps?, concurrency?, durationSec?}`，发 `POST /generator/start`

- [ ] **Step 1: 改 `startStress` 签名与 body** — 替换现有第 15 行：

```js
// opts: { qps?, concurrency?, durationSec? } —— 不传的字段不发送，后端保持原值/默认。
// durationSec 留空/<=0 = 不限（跑到手动 /stop）。
export const startStress = (studentId, opts = {}) =>
  gen.post('/start', { studentId, ...opts })
```

- [ ] **Step 2: 同步更新文件顶部契约注释** — 把第 8 行的端点契约改为：

```js
//   POST /start {studentId, qps?, concurrency?, durationSec?} → {ok, status:{running,activeJourneys,qps,concurrency,journeys,errors,studentId,remainingSec}}
```

- [ ] **Step 3: Commit**

```bash
git add db-course-crowd-frontend/src/api/generator.js
git commit -m "feat(crowd-fe): startStress 透传 qps/concurrency/durationSec"
```

---

## Task 5: BenchmarkStress.vue 配置区 UI

**Files:**
- Modify: `db-course-crowd-frontend/src/views/BenchmarkStress.vue`（template 的 `.ctrl-row` 与 `.status`；script 的 ref + `start()`）

**Interfaces:**
- Consumes: `startStress(studentId, opts)`（Task 4）、`useStudentIdStore`（既有）
- Produces: UI 配置区 + 状态区显示 `remainingSec`

- [ ] **Step 1: 改 template —— 配置区** — 替换现有 `<div class="ctrl-row">…</div>`（第 5–11 行）为：

```html
    <div class="ctrl-row">
      <span>目标学生：</span>
      <el-input v-model="sid" style="width:140px" placeholder="如 t01" />
      <span class="dim-label">目标 QPS：</span>
      <el-input-number v-model="cfg.qps" :min="1" :max="500" :step="10" size="small" />
      <span class="dim-label">并发旅程：</span>
      <el-input-number v-model="cfg.concurrency" :min="1" :max="100" :step="1" size="small" />
      <span class="dim-label">时长(秒)：</span>
      <el-input-number v-model="cfg.durationSec" :min="0" :max="3600" :step="10" size="small" placeholder="0=不限" />
      <el-button type="success" @click="start" :disabled="running">启动压测</el-button>
      <el-button type="danger"  @click="stop"  :disabled="!running">停止</el-button>
      <el-button @click="refresh">刷新状态</el-button>
    </div>
```

> 时长 `:min="0"`：0 = 不限（与后端 `durationSec<=0 → 不限` 一致）。`el-input-number` 清空会得 `undefined`，后端也按不限处理。

- [ ] **Step 2: 改 template —— 状态区加剩余时间** — 替换现有 `<div class="status" v-if="status">…</div>`（第 12–16 行）为：

```html
    <div class="status" v-if="status">
      <p>运行中：{{ status.running ? '是' : '否' }}</p>
      <p>并发：{{ status.activeJourneys }} | QPS：{{ status.qps }} | 已完成旅程：{{ status.journeys }}</p>
      <p>剩余时间：{{ status.remainingSec == null ? '不限' : status.remainingSec + ' s' }}</p>
      <p>错误数：{{ status.errors }}</p>
    </div>
```

- [ ] **Step 3: 改 script —— 加 cfg ref + start 带参** — 在 `const sid = ref(...)` 之后加 `cfg`，并把 `start()` 改为带参。替换现有 script 中 `const sid ...` 到 `start` 函数结束（约第 30–42 行）：

```js
const sid = ref(sidStore.id || '')
const cfg = ref({ qps: 20, concurrency: 10, durationSec: 60 })
const running = ref(false)
const status = ref(null)
let timer = null
async function start() {
  // 学生 ID 可留空：留空时生成器不带 X-Student-Id，crowd-api 走【公共默认】后端、
  // dining-api 写【固定库】——即压测老师的无前缀表（不带 <id> 前缀的表）。
  // 填了 ID 则压该学生按切换器（顶栏 DbBackendTabs）设定的默认后端实现。
  // 三参数与 studentId 正交：qps=令牌桶上限、concurrency=worker 数、durationSec=到点自动停（0/空=不限）。
  const id = (sid.value || '').trim()
  const target = id || '老师/公共表（无 <id> 前缀）'
  try {
    await startStress(id, { qps: cfg.value.qps, concurrency: cfg.value.concurrency, durationSec: cfg.value.durationSec })
    running.value = true
    ElMessage.success(`已启动压测 → ${target}`)
    refresh()
  } catch (e) { ElMessage.error('启动失败') }
}
```

- [ ] **Step 4: 加 `.dim-label` 样式** — 在 `<style scoped>` 里追加：

```css
.dim-label { color: #606266; font-size: 13px; margin-left: 4px; }
```

- [ ] **Step 5: 前端构建验证**

Run: `cd db-course-crowd-frontend && npm run build`
Expected: build 成功，无 Vue 编译错误。

- [ ] **Step 6: Commit**

```bash
git add db-course-crowd-frontend/src/views/BenchmarkStress.vue
git commit -m "feat(crowd-fe): 压测页加 QPS/并发/时长 配置区 + 剩余时间显示"
```

---

## Task 6: 端到端验证（集群生成器 + 前端 UI）

> 这个 task 不写新代码，只验证 Task 2/3/5 的端到端行为。生成器跑在 K8s（连真 mysql），需有生成器 pod 名。

**Files:** 无

- [ ] **Step 1: 部署改动到集群**（或本地起生成器）

生成器镜像重建并部署到 `bigdata-infra-mxk`：
```bash
# 生成器是 data-generator 镜像，改动后重建推送 + rollout（具体由 CI/部署脚本完成）
kubectl -n bigdata-infra-mxk rollout status deployment/data-generator
```
前端同理（`dining-frontend`/`crowd-frontend` 之一含此页的是 crowd-frontend）：
```bash
kubectl -n bigdata-infra-mxk rollout status deployment/crowd-frontend
```

- [ ] **Step 2: curl 验证时长自动停止**（生成器 admin 端）

找到生成器 admin port（`--admin-port`，经 nginx `/generator/` 反代）。发起一个 2 秒时长的压测：

```bash
# 经 crowd-frontend 的 nginx 反代打 admin（学生 ID 留空 = 压老师表）
curl -s -X POST http://ad.cdp.bbt.sspu.edu.cn/generator/start \
  -H 'Content-Type: application/json' \
  -d '{"studentId":"", "qps":50, "concurrency":5, "durationSec":2}' | python3 -m json.tool
```
Expected: `{ok:true, status:{running:true, qps:50, concurrency:5, remainingSec:2, ...}}`

等 ~3 秒后查状态：
```bash
curl -s http://ad.cdp.bbt.sspu.edu.cn/generator/status | python3 -m json.tool
```
Expected: `running:false, remainingSec:0`（时长到期自动停）✓

- [ ] **Step 3: 「不限」语义验证**

```bash
curl -s -X POST http://ad.cdp.bbt.sspu.edu.cn/generator/start \
  -H 'Content-Type: application/json' \
  -d '{"studentId":"", "durationSec":0}' | python3 -m json.tool
```
Expected: `status.remainingSec: null`（不限）+ `running:true`，需手动 `/stop` 才停。
清理：`curl -s -X POST http://ad.cdp.bbt.sspu.edu.cn/generator/stop`

- [ ] **Step 4: 前端 UI 手动验证**

打开 `https://ad.cdp.bbt.sspu.edu.cn/admin/benchmark/stress`（或 `/benchmark/stress`）：
- 配置区出现「目标 QPS / 并发旅程 / 时长(秒)」三个输入框，默认 20/10/60 ✓
- 填学生 ID `t01` + 时长 `10` → 启动 → 状态区显示「剩余时间：10 s」并逐秒递减 ✓
- ~10 秒后自动停，启动按钮恢复可点 ✓
- 留空学生 ID → 启动 → 提示「老师/公共表」 ✓（既有语义未破坏）

- [ ] **Step 5: 全部通过后，合并分支**

```bash
git checkout master
git merge docs/spec-benchmark-stress-qps   # 或走 MR
```

---

## Self-Review

**1. Spec coverage**（对照 spec 各节）：
- §3.3 后端 runLoop/stopAt/_expired/getStatus.remainingSec → Task 1（纯函数）+ Task 2（接入）✓
- §3.3 admin /start 透传 concurrency+durationSec → Task 3 ✓
- §3.4 前端 startStress opts → Task 4 ✓
- §3.4 BenchmarkStress.vue UI + 默认值 + 范围 + 剩余时间 → Task 5 ✓
- §3.5 与留空学生ID语义共存 → Task 6 Step 3/4 验证 ✓
- §4 默认值/范围 → Task 5 cfg（20/10/60）+ el-input-number min/max（1-500/1-100/0-3600）✓
- §5 测试 → Task 1 单测 + Task 6 端到端 ✓

**2. Placeholder scan**：无 TBD/TODO；每个 code step 都给了完整代码；命令给了 expected output ✓

**3. Type consistency**：
- `computeStopAt`/`isExpired`/`remainingSec` 在 Task 1 定义，Task 2 调用，名字一致 ✓
- `runLoop(durationSec)` Task 2 定义、Task 3 调用，签名一致 ✓
- `startStress(studentId, opts)` Task 4 定义、Task 5 调用，签名一致 ✓
- `remainingSec` 字段：Task 2 getStatus 产出、Task 5 UI 消费、Task 6 curl 验证，名字一致 ✓
- `durationSec` 语义（<=0/空=不限）在 Task 1（computeStopAt）、Task 3（注释）、Task 4（注释）、Task 5（min=0 + placeholder）、Task 6（Step 3 验证）全文一致 ✓

无问题，计划可执行。
