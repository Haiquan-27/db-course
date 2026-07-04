# 压测页面加 QPS / 并发 / 时长 配置

> 设计日期：2026-07-05
> 范围：广告平台（crowd-frontend）压测控制页 `BenchmarkStress.vue` + 数据生成器 admin/realtime 后端。
> 目标：让学生在压测页配置「目标 QPS / 并发旅程数 / 压测时长」，到点自动停止。

---

## 1. 背景与动机

当前 `BenchmarkStress.vue`（广告平台侧边栏 → 压测控制，路由 `/benchmark/stress`）只有：

- 「目标学生」输入框
- 启动 / 停止 / 刷新状态 按钮
- 状态显示：运行中、并发（`activeJourneys`）、QPS（`qps`）、已完成旅程、错误数

其中 `并发` / `QPS` 是**只读的状态展示**（来自 `status.qps` / `status.activeJourneys`），用户无法设定压测强度；压测一旦启动就跑到手动 `/stop`，没有时长上限。无法做「以固定强度压 N 秒」这类标准压测。

### 探索结论（改动范围比预想小）

生成器后端**已经支持 QPS 与并发**：

- `realtime-generator.js`
  - `this.qps = opts.qps || 20`（令牌桶 `TokenBucket` 限速）
  - `this.concurrency = opts.concurrency || 10`（worker 数）
  - `setQps(q)` 重建令牌桶；运行时改 `concurrency` 通过 `_workerLoop` 内 `targetActive = concurrency * weight` 间接生效
  - `getStatus()` 已返回 `{running, qps, concurrency, activeJourneys, journeys, errors, studentId, ...}`
- `admin-server.js`
  - `POST /start {studentId?, qps?}` → `setStudentId` + `setQps` + 启动 loop
  - `POST /config {studentId?, qps?, concurrency?}` → 运行时改配置（不启动）
  - `GET /status` → `getStatus()`
- 前端 `api/generator.js` 的 `startStress(studentId)` **只传了 studentId**——契约注释里写明支持 `qps?`，但调用没带。

**结论：这次主要是前端补 UI + 传参。后端只需两处小补：`/start` 透传 `concurrency`，以及新增「时长自动停止」（生成器内置）。**

---

## 2. 目标 / 非目标

### 目标

1. 用户可在压测页配置 **目标 QPS**（令牌桶限速上限）
2. 用户可在压测页配置 **并发旅程数**（worker 数）
3. 用户可在压测页配置 **压测时长**，到点自动停止（生成器内置计时，前端关页面也生效）

### 非目标（YAGNI）

- 运行中动态改参数（`/config` 后端支持，前端不暴露，避免状态复杂）
- 实测 QPS 统计（`activeJourneys` / `journeys` 已够观察；实测吞吐后续可加）
- 压测历史 / 多后端对比（归 `StorageBenchmark` 页）

---

## 3. 设计

### 3.1 UI（`BenchmarkStress.vue`）

现有「目标学生 + 启停」一行，扩成一块配置区：

```
┌─ 压测配置 ─────────────────────────────────────┐
│ 目标学生 [t01   ]   目标 QPS [  20 ]           │
│ 并发旅程 [  10 ]   时长(秒) [  60 ]            │
│ [启动压测]  [停止]  [刷新状态]                  │
├─ 状态 ───────────────────────────────────────── │
│ 运行中:是  并发:8  QPS:20  剩余:42s            │
│ 已完成旅程:123  错误数:0                       │
└─────────────────────────────────────────────────┘
```

- 三个 `el-input-number`：目标 QPS、并发旅程、时长(秒)
- 状态区增加「剩余时间」（来自 `status.remainingSec`，`null` 表示不限）

### 3.2 数据流

```
BenchmarkStress.vue
  └─ api/generator.js startStress(studentId, {qps, concurrency, durationSec})
       └─ POST /generator/start  {studentId, qps, concurrency, durationSec}
            └─ admin-server.js /start
                 ├─ setStudentId / setQps / this.concurrency =
                 └─ sim.runLoop(durationSec)
                      ├─ this.stopAt = durationSec>0 ? now+durationSec*1000 : 0
                      └─ _workerLoop: while(running && !_expired()) …
                           到点 → _runLoopGuarded finally: running=false
            ← getStatus() 增 remainingSec
```

### 3.3 后端改动

**`scripts/data-generator/admin-server.js`** — `/start` handler 扩展接收 `concurrency` + `durationSec`：

```js
app.post('/start', async (req, res) => {
  const { studentId, qps, concurrency, durationSec } = req.body || {};
  if (studentId !== undefined) sim.setStudentId(studentId);
  if (qps) sim.setQps(qps);
  if (concurrency) sim.concurrency = concurrency;
  if (!sim.running) sim.runLoop(durationSec).catch(...);
  res.json({ ok: true, status: sim.getStatus() });
});
```

**`scripts/data-generator/realtime-generator.js`**：

- 构造器加 `this.stopAt = 0`
- `runLoop(durationSec)`：
  ```js
  async runLoop(durationSec) {
    this.running = true;
    this.stopAt = durationSec > 0 ? Date.now() + durationSec * 1000 : 0;
    await this._runLoopGuarded();
  }
  ```
- 新增 `_expired()` = `this.stopAt > 0 && Date.now() >= this.stopAt`
- `_workerLoop` 循环条件 `while (this.running)` → `while (this.running && !this._expired())`
- `_runLoopGuarded` 的 `finally`：`if (this._expired()) this.running = false`（确保到期后 status 转为非运行）
- `getStatus()` 增字段：`remainingSec: this.stopAt ? Math.max(0, Math.round((this.stopAt - Date.now())/1000)) : null`

### 3.4 前端改动

**`db-course-crowd-frontend/src/api/generator.js`**：

```js
export const startStress = (studentId, opts = {}) =>
  gen.post('/start', { studentId, ...opts })   // opts = {qps, concurrency, durationSec}
```

**`db-course-crowd-frontend/src/views/BenchmarkStress.vue`**：

- 加 reactive 配置：`{ qps: 20, concurrency: 10, durationSec: 60 }`（默认值，见 §4）
- 模板加 3 个 `el-input-number`（带 min/max/step，范围见 §4）
- `start()` 调 `startStress(id, { qps, concurrency, durationSec })`
- 状态区显示 `剩余: {{ status.remainingSec==null ? '不限' : status.remainingSec+'s' }}`

### 3.5 与既有语义共存

- **「留空学生 ID = 压老师表」不变**：参数和 studentId 正交。留空 studentId 仍走公共默认 / 老师无前缀表，只是多带 qps/concurrency/durationSec。
- 时长到期 → 生成器置 `running=false` → 前端 3s 轮询同步显示停止。
- 手动「停止」按钮仍随时可点（`/stop` 不受 stopAt 影响）。

---

## 4. 默认值 / 范围

| 参数 | 默认 | 范围 | 说明 |
|---|---|---|---|
| 目标 QPS | 20 | 1–500 | 令牌桶限速上限 |
| 并发旅程 | 10 | 1–100 | worker 数（`_workerLoop` 实例数） |
| 时长(秒) | 60 | 10–3600 | 到点自动停；`durationSec<=0` 或留空 = 不限（跑到手动停止） |

默认值与生成器现有 fallback（`qps=20`、`concurrency=10`）一致，保证未传参时行为不变。

---

## 5. 测试

- **后端单元**：`runLoop(durationSec=1)` 启动后，等 ~1.2s 断言 `getStatus().running === false` 且 `remainingSec === 0`；`runLoop()`（不传）持续运行直到 `stop()`。
- **后端 admin**：`POST /start {qps:50, concurrency:5, durationSec:2}` → 200 + `status.qps===50 && concurrency===5`，~2s 后 `GET /status` 的 `running===false`。
- **前端手动**：UI 输入三参数 → 启动 → 状态区显示「剩余」倒推 → 到点自动停（按钮恢复可启动）。

---

## 6. 改动文件清单

| 文件 | 改动 |
|---|---|
| `scripts/data-generator/admin-server.js` | `/start` body 增 `concurrency` + `durationSec` 透传 |
| `scripts/data-generator/realtime-generator.js` | `runLoop(durationSec)`、`stopAt`、`_expired()`、workerLoop 条件、`getStatus` 增 `remainingSec` |
| `db-course-crowd-frontend/src/api/generator.js` | `startStress(studentId, opts)` 透传三参数 |
| `db-course-crowd-frontend/src/views/BenchmarkStress.vue` | 配置区 UI + 默认值 + 范围校验 + 状态区剩余时间 |

---

## 7. 相关文档

- 前端后端切换 UI（压测页语义总览）：[`architecture/frontend-backend-switch.md`](../../architecture/frontend-backend-switch.md) §3–§4
- 原始设计（功能 A 人工体验 / 功能 B 压测、header 与隔离模型）：[`2026-06-27-dining-crowd-backend-switch-design.md`](./2026-06-27-dining-crowd-backend-switch-design.md)
