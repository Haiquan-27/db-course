# 生成器与部署实现计划（Plan 3: data-generator + nginx + helm）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 数据生成器改造为携带 `X-Student-Id` + 生产化（暴露 admin API 供 crowd-frontend benchmark 页启停/选学生压测）；nginx 撤掉 crowd 多实例 map 回归单一反代 + 加 `/crowd-api/`、`/generator/` 反代；撤 `crowd-api-backends.yaml`；helm crowd-api 已是单实例（确认即可）。

**Architecture:** 生成器仍直连 `dining-api-svc`（不经 nginx），但每个请求带 `X-Student-Id`；dining-api 透传给 crowd-api（Plan 1），crowd-api 按学生默认路由 → 压垮该学生实现。生成器内嵌 express admin server，crowd-frontend benchmark 页经 nginx `/generator/` 调它。nginx 不再做 header 分流（路由在应用层）。

**Tech Stack:** Node.js 20 / axios 1.6 / commander 12 / express 4（新加）/ ESM。K8s nginx（openresty 镜像，strategy-nginx-deploy.yaml ConfigMap）。helm。

**依赖：** Plan 1 后端（dining-api 透传 + crowd-api 按学生路由 + `/admin/storage-default`）+ Plan 2 前端（crowd-frontend benchmark 页）。

## Global Constraints

（摘自 spec §5.5/§5.6/§9）
1. 生成器携带 `X-Student-Id`，**不携带任何数据库选择 header**（X-Crowd-Backend 等）。走哪个实现由后端按该学生默认决定。
2. 生成器零业务逻辑改动（用户旅程不变），只加 header + admin API。
3. nginx 不做 header 分流、不引入 lua；撤 crowd 多实例 map。
4. dining-api 仍是生成器流量入口（`--api-base http://dining-api-svc:8080` 不变）。

## File Structure

**数据生成器（scripts/data-generator/）**
- Modify: `package.json` —— 加 `express` 依赖
- Modify: `realtime-generator.js` —— ApiClient 加 X-Student-Id（axios default header + setStudentId）；CLI 加 `--student-id`/`--admin-port`；RealtimeSimulator 拆 `prepare()`/`runLoop()`/`stop()`/`setStudentId()`/`setQps()`；main 改为先 prepare + 启动 admin server
- Create: `admin-server.js` —— express admin API（start/stop/status/config）
- Modify: `worker.js:187-189` —— batch 回放补 X-Student-Id

**部署（deploy/）**
- Modify: `deploy/k8s/nginx-strategy/strategy-nginx-deploy.yaml` —— 删 map 块(L71-99) + 删 `proxy_set_header X-DB-Backend`(L69) + `$crowd_api_backend`→单一 `crowd-api-svc` + 加 `/crowd-api/`、`/generator/` 反代
- Delete: `deploy/k8s/app/crowd-api-backends.yaml`（整文件）
- Modify: `deploy/k8s/realtime-generator-deployment.yaml` —— 加 admin containerPort + 新建 Service + `--student-id`/`--admin-port` args + 修 broken initContainer
- Confirm: `deploy/helm/db-course/templates/tenant/crowd-api.yaml`（已是单实例全存储，不改）

---

## Task 1: 数据生成器 — package.json 加 express

**Files:**
- Modify: `scripts/data-generator/package.json`

- [ ] **Step 1: 加依赖**

`package.json` dependencies 加 `"express": "4.19"`。

- [ ] **Step 2: 安装 + 验证**

Run: `cd scripts/data-generator && npm install`
Expected: express 装入 node_modules，`node -e "import('express')"` 成功（ESM）。

- [ ] **Step 3: 提交**

```bash
git add scripts/data-generator/package.json scripts/data-generator/package-lock.json
git commit -m "build(data-generator): 加 express 依赖（admin API）" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 2: 数据生成器 — ApiClient/CLI/RealtimeSimulator 加 X-Student-Id 与控制钩子

**Files:**
- Modify: `scripts/data-generator/realtime-generator.js:166-174,192-196,740-759,1046-1078`

**Interfaces:**
- Produces: 每个请求带 `X-Student-Id`；CLI 支持 `--student-id`/`--admin-port`；RealtimeSimulator 暴露 `prepare()`/`runLoop()`/`stop()`/`setStudentId()`/`setQps()`/`getStatus()` 供 admin server 调用

- [ ] **Step 1: ApiClient 加 X-Student-Id 默认 header + setStudentId**

`realtime-generator.js:192-196` ApiClient 构造改为：
```js
class ApiClient {
  constructor(baseURL, logger, studentId = '') {
    this.logger = logger;
    this.http = axios.create({
      baseURL, timeout: 15000,
      headers: { 'X-Student-Id': studentId || '' }   // 全局默认：所有请求（含匿名）都带
    });
  }
  setStudentId(sid) {
    this.http.defaults.headers.common['X-Student-Id'] = sid || '';
  }
  // ... _get/_post/_put 不变（session.authHeaders 合并时 X-Student-Id 由 default 提供）
```
> axios 请求时 `headers: session.authHeaders`（L200/210/220）会与 `defaults.headers` 合并，X-Student-Id 从 default 兜底，匿名请求（authHeaders={}）也带上。

- [ ] **Step 2: RealtimeSimulator 构造接收 studentId + 拆 prepare/runLoop + stop/控制**

`realtime-generator.js:740-759` 构造改：
```js
constructor(opts) {
  this.apiBase = opts.apiBase || 'http://localhost:8080';
  this.concurrency = opts.concurrency || 10;
  this.qps = opts.qps || 20;
  this.simUsers = opts.simUsers || 100;
  this.anonymousRatio = opts.anonymousRatio ?? 0.99;
  this.studentId = opts.studentId || '';
  this.adminPort = opts.adminPort || 0;
  this.api = new ApiClient(this.apiBase, console, this.studentId);
  this.bucket = new TokenBucket(this.qps);
  this.sessions = []; this.restaurants = []; this.engine = null;
  this.running = false; this.activeJourneys = 0;
  this.stats = { journeys: 0, errors: 0 };
  this._loopRunning = false;   // 防止 runLoop 重入
}
```

把原 `start()`（L761-795）拆为 `prepare()` + `runLoop()`，并新增控制方法：
```js
async prepare() {
  await this._loadRestaurants();
  await this._initSessions();
  this.engine = new JourneyEngine(this.api, this.restaurants, console);
}
async start() {           // 兼容旧 CLI 直接跑
  if (this.running) return;
  await this.prepare();
  this._setupShutdown();
  this._printStatsLoop();
  this.running = true;
  await this._runLoopGuarded();
}
async runLoop() {         // admin /start 用（已 prepare）
  this.running = true;
  await this._runLoopGuarded();
}
async _runLoopGuarded() {
  if (this._loopRunning) return;
  this._loopRunning = true;
  try {
    const workers = [];
    for (let i = 0; i < this.concurrency; i++) workers.push(this._workerLoop(i));
    await Promise.all(workers);
  } finally { this._loopRunning = false; }
}
stop() { this.running = false; }     // admin /stop：workerLoop 检查 running 退出
setStudentId(sid) { this.studentId = sid; this.api.setStudentId(sid); }
setQps(q) { this.qps = q; this.bucket = new TokenBucket(q); }
getStatus() {
  return { running: this.running, activeJourneys: this.activeJourneys,
           qps: this.qps, concurrency: this.concurrency,
           journeys: this.stats.journeys, errors: this.stats.errors,
           studentId: this.studentId };
}
```
> `_workerLoop`（L958-987）检查 `this.running` 已有（L960），无需改；它退出后 Promise.all resolve，`_runLoopGuarded` 结束。/start 再调 runLoop 重启。

- [ ] **Step 3: CLI 加 --student-id / --admin-port**

`realtime-generator.js:1046-1058` commander options 加：
```js
.option('--student-id <id>', 'X-Student-Id header value (which student to stress)', '')
.option('--admin-port <port>', 'Enable admin API server on this port (0=off)', '0')
```
`main` 里构造 opts 加 `studentId: opts.studentId, adminPort: parseInt(opts.adminPort)`（L1062-1073）。

- [ ] **Step 4: 跑通验证（无 admin，CLI 直接跑）**

Run: `cd scripts/data-generator && node realtime-generator.js --api-base http://localhost:8080 --student-id t01 --concurrency 2 --qps 5 --sim-users 5`
Expected: 启动正常；抓请求看 header 带 `X-Student-Id: t01`（可用 `--api-base` 指向一个 echo 服务或 mitmproxy 验证）。

- [ ] **Step 5: 提交**

```bash
git add scripts/data-generator/realtime-generator.js
git commit -m "feat(data-generator): ApiClient 带 X-Student-Id + CLI 参数 + 模拟器控制钩子" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 3: 数据生成器 — admin-server.js（express）+ main 接线

**Files:**
- Create: `scripts/data-generator/admin-server.js`
- Modify: `scripts/data-generator/realtime-generator.js`（main 段，启动 admin）

**Interfaces:**
- Produces: express admin server，端点 `POST /start {studentId,qps?}`、`POST /stop`、`GET /status`、`POST /config {studentId?,qps?,concurrency?}`

- [ ] **Step 1: 新建 admin-server.js**

```js
// admin-server.js
import express from 'express';
export function startAdminServer(sim, port) {
  const app = express();
  app.use(express.json());
  app.post('/start', async (req, res) => {
    try {
      const { studentId, qps } = req.body || {};
      if (studentId) sim.setStudentId(studentId);
      if (qps) sim.setQps(qps);
      if (!sim.running) await sim.runLoop();
      res.json({ ok: true, status: sim.getStatus() });
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  app.post('/stop', (req, res) => { sim.stop(); res.json({ ok: true, status: sim.getStatus() }); });
  app.get('/status', (req, res) => res.json(sim.getStatus()));
  app.post('/config', (req, res) => {
    const { studentId, qps, concurrency } = req.body || {};
    if (studentId) sim.setStudentId(studentId);
    if (qps) sim.setQps(qps);
    if (concurrency) sim.concurrency = concurrency;
    res.json({ ok: true, status: sim.getStatus() });
  });
  app.listen(port, () => console.log(`[admin] listening on :${port}`));
  return app;
}
```

- [ ] **Step 2: main 接线（admin 模式 vs 自动跑）**

`realtime-generator.js` main 段（L1060-1078）改为：
```js
const sim = new RealtimeSimulator({ /* opts, 含 studentId, adminPort */ });

if (opts.adminPort > 0) {
  // 生产/admin 模式：prepare 后待命，admin /start 触发
  sim.prepare().then(() => {
    import('./admin-server.js').then(({ startAdminServer }) => startAdminServer(sim, opts.adminPort));
  }).catch(err => { console.error('prepare failed:', err); process.exit(1); });
} else {
  // 兼容旧 CLI：直接跑
  sim.start().catch(err => { console.error('start failed:', err); process.exit(1); });
}
```

- [ ] **Step 3: 本地验证 admin 模式**

Run:
```bash
cd scripts/data-generator
node realtime-generator.js --api-base http://localhost:8080 --admin-port 9099 --concurrency 2 --qps 5 --sim-users 5 &
sleep 8
curl -s localhost:9099/status
curl -s -X POST localhost:9099/start -H 'Content-Type: application/json' -d '{"studentId":"t01"}'
curl -s localhost:9099/status
curl -s -X POST localhost:9099/stop
```
Expected: prepare 完成后 admin 监听 9099；/status 返回 running:false；/start 后 running:true + studentId:t01；/stop 后 running:false。

- [ ] **Step 4: 提交**

```bash
git add scripts/data-generator/admin-server.js scripts/data-generator/realtime-generator.js
git commit -m "feat(data-generator): express admin API（启停/选学生/状态/配置）" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 4: 数据生成器 — worker.js batch 回放补 X-Student-Id

**Files:**
- Modify: `scripts/data-generator/worker.js:187-189`

**Interfaces:**
- Produces: master-coordinator 的 http/kafka batch 模式也带 X-Student-Id（由 master 透传）

- [ ] **Step 1: worker 接收并注入 studentId**

`worker.js` 构造（L52-58）加 `this.studentId = options.studentId || ''`。
`worker.js:187-190` headers 改：
```js
headers: { 'Content-Type': 'application/json', 'X-Student-Id': this.studentId }
```

`master-coordinator.js` 构造 RealtimeWorker/worker 处（grep `new Worker\|apiBase`）透传 `studentId`；CLI（L894-908）加 `.option('--student-id <id>', '', '')` 并传入。

- [ ] **Step 2: 验证编译**

Run: `cd scripts/data-generator && node worker.js --help 2>&1 | head` 或 `node -c worker.js`（ESM 用 `node --check`）
Expected: 无语法错。

- [ ] **Step 3: 提交**

```bash
git add scripts/data-generator/worker.js scripts/data-generator/master-coordinator.js
git commit -m "feat(data-generator): batch 回放 worker 带 X-Student-Id" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 5: nginx — 撤 crowd 多实例 map + 改单实例 + 加 /crowd-api/ /generator/ 反代

**Files:**
- Modify: `deploy/k8s/nginx-strategy/strategy-nginx-deploy.yaml`

- [ ] **Step 1: 删除 map 块与 X-DB-Backend 透传**

删除 `strategy-nginx-deploy.yaml:71-99`（两个 `map $http_x_db_backend {...}` 块及上方注释）。
删除 `:69` 的 `proxy_set_header X-DB-Backend $http_x_db_backend;`。
删除 `:220` 的 `proxy_set_header X-DB-Backend $http_x_db_backend;`。

- [ ] **Step 2: 新增单一 upstream 变量**

在 http 块（原 map 位置）加：
```nginx
set $crowd_api crowd-api-svc.bigdata-infra-mxk.svc.sspu.local:8081;   # helm 单实例
```
> `set` 在 server 块内更合适；若 http 块不允许 set，在每个用到 crowd 的 server 块顶部加 `set $crowd_api crowd-api-svc.bigdata-infra-mxk.svc.sspu.local:8081;`（参照原 `$dining_api` L106 的写法）。

- [ ] **Step 3: 替换所有 $crowd_api_backend / $crowd_api_benchmark 引用**

把 `:142,147,152,156`（api.ad server）和 `:209,214`（ad.cdp server）里的 `$crowd_api_backend` / `$crowd_api_benchmark` 全部替换为 `$crowd_api`。

- [ ] **Step 4: 加 /crowd-api/ 与 /generator/ 反代（供 Plan 2 前端用）**

在 `dine.cdp.bbt.sspu.edu.cn` server 块（L176-196）加：
```nginx
location /crowd-api/ {
    proxy_pass http://crowd-api-svc.bigdata-infra-mxk.svc.sspu.local:8081/;
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
}
location /generator/ {
    proxy_pass http://realtime-generator-svc.bigdata-infra-mxk.svc.sspu.local:9099/;
    proxy_set_header Host $host;
}
```
> generator-svc 在 Task 7 创建。/crowd-api/ 让 dining-frontend 顶栏能调 crowd-api `/admin/storage-default`；/generator/ 让 crowd-frontend benchmark 页调生成器 admin。

- [ ] **Step 5: 部署 + 验证**

Run:
```bash
kubectl -n bigdata-infra-mxk rollout restart deployment/nginx-strategy  # 按实际 deploy 名
# 验证 crowd 走单实例
curl -s -H "X-Student-Id: t01" http://api.ad.cdp.bbt.sspu.edu.cn/api/crowd/<id> -i | grep -i x-backend
```
Expected: 响应仍正常（crowd-api 单实例服务），X-Backend 头来自 crowd-api 应用层（hbase/mysql 等）。无 502（多实例 svc 已撤）。

- [ ] **Step 6: 提交**

```bash
git add deploy/k8s/nginx-strategy/strategy-nginx-deploy.yaml
git commit -m "refactor(nginx): 撤 crowd 多实例 map 回归单实例；加 /crowd-api/ /generator/ 反代" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 6: 部署 — 撤 crowd-api-backends.yaml

**Files:**
- Delete: `deploy/k8s/app/crowd-api-backends.yaml`

- [ ] **Step 1: 删文件**

Run: `git rm deploy/k8s/app/crowd-api-backends.yaml`

- [ ] **Step 2: 确认集群无残留 4 实例**

Run: `kubectl -n bigdata-infra-mxk get deploy | grep crowd-api`
Expected: 仅 `crowd-api`（helm 单实例）。若仍有 `crowd-api-hbase/mysql/...` 残留，手动 `kubectl delete deploy crowd-api-hbase crowd-api-mysql crowd-api-mysql-graph crowd-api-mysql-json` 及对应 svc。

- [ ] **Step 3: 提交**

```bash
git add -A deploy/k8s/app/
git commit -m "chore(deploy): 撤 crowd-api-backends.yaml 多实例（应用层路由取代）" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 7: 部署 — realtime-generator 加 admin port + Service + 修 initContainer

**Files:**
- Modify: `deploy/k8s/realtime-generator-deployment.yaml`

- [ ] **Step 1: 加 admin containerPort + args**

`realtime-generator-deployment.yaml` container（L48-82）改：
- args 加 `--admin-port 9099`、`--student-id ""`（默认空，由 admin /start 设）：
```yaml
args:
  - "--api-base"
  - "http://dining-api-svc:8080"
  - "--concurrency"
  - "200"
  - "--qps"
  - "500"
  - "--sim-users"
  - "100000"
  - "--anonymous-ratio"
  - "0.99"
  - "--admin-port"
  - "9099"
  - "--mysql-host"
  - "mysql-svc"
  - "--mysql-user"
  - "root"
  - "--mysql-password"
  - "dbcourse123"
```
- ports 加 admin：
```yaml
ports:
  - containerPort: 9099
    name: admin
```

- [ ] **Step 2: 修 broken initContainer（挂载脚本）**

原 initContainer（L35-47）只 echo，`/app` 是空 emptyDir，运行时找不到脚本。改为用 ConfigMap 挂脚本，或直接用含脚本的镜像。最简：用 git clone 或镜像内置。若已有生成器镜像，改 initContainer 为：
```yaml
initContainers:
- name: copy-scripts
  image: <generator-image-with-scripts>   # 或用 git clone 镜像
  command: ['sh', '-c', 'cp -r /scripts/. /app/']
  volumeMounts:
  - name: app
    mountPath: /app
```
> 若暂无专用镜像，最小修复：把 `emptyDir` 换成挂 ConfigMap（含 realtime-generator.js 等脚本），或用 `node:20-slim` + initContainer `git clone`。**这步需根据实际 CI 镜像策略定**——本任务标注为"必须修复的已知 broken 点"，具体镜像方案在执行时与 CI（`.gitlab-ci.yml` 生成器镜像）对齐。

- [ ] **Step 3: 新建 admin Service**

在 deployment.yaml 末尾追加（或新建 `realtime-generator-service.yaml`）：
```yaml
---
apiVersion: v1
kind: Service
metadata:
  name: realtime-generator-svc
  namespace: bigdata-infra-mxk
spec:
  selector:
    app: realtime-generator
  ports:
    - name: admin
      port: 9099
      targetPort: 9099
```

- [ ] **Step 4: 部署 + 验证 admin 可达**

Run:
```bash
kubectl -n bigdata-infra-mxk apply -f deploy/k8s/realtime-generator-deployment.yaml
kubectl -n bigdata-infra-mxk rollout status deployment/realtime-generator
kubectl -n bigdata-infra-mxk exec deploy/realtime-generator -- wget -qO- localhost:9099/status
```
Expected: pod 起来，admin /status 返回 JSON（running:false）。nginx `/generator/status` 经 Task 5 反代也能 curl 到。

- [ ] **Step 5: 提交**

```bash
git add deploy/k8s/realtime-generator-deployment.yaml
git commit -m "feat(deploy): realtime-generator 加 admin port + Service + 修脚本挂载" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 8: helm crowd-api 确认（已是单实例全存储）

**Files:**
- Confirm: `deploy/helm/db-course/templates/tenant/crowd-api.yaml`（不改，仅核对）

- [ ] **Step 1: 核对 env 已连全存储**

Run: `grep -A2 'SPRING_PROFILES_ACTIVE\|HBASE_ZOOKEEPER_QUORUM\|NEO4J_URI\|MONGODB_URI' deploy/helm/db-course/templates/tenant/crowd-api.yaml`
Expected: `prod,hbase,neo4j,mongo`（L48-49）+ HBASE/NEO4J/MONGODB env 全在（agent 确认 L82/87/97）。crowd-api 单实例已连所有存储，**无需改**。

- [ ] **Step 2: 部署后核对 crowd-api 单实例健康**

Run:
```bash
helm upgrade db-course deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml -n bigdata-infra-mxk
kubectl -n bigdata-infra-mxk get deploy crowd-api
kubectl -n bigdata-infra-mxk exec deploy/crowd-api -- wget -qO- localhost:8081/actuator/health
```
Expected: crowd-api 单实例 Running + health UP（依赖 Plan 1 Task 10 配置合并完成，HBase/Neo4j/Mongo 真实可连）。

- [ ] **Step 3: 无代码改动，无需提交（仅核对）**

> 若核对发现 env 缺失（如某存储 env 没配），补到 crowd-api.yaml env 段再提交。

---

## Self-Review

**Spec coverage（spec §5.5 生成器 / §5.6 nginx / §8 部署影响）：**
- §5.5 携带 X-Student-Id（非 db header）→ Task 2（ApiClient default header）✓
- §5.5 生产化 + admin API（启停/选学生/状态）→ Task 3 ✓
- §5.5 后端按 studentId 路由 → Plan 1 crowd-api（依赖）✓
- §5.6 撤 crowd 多实例 map → Task 5 ✓
- §5.6 nginx 单一反代 → Task 5 ✓
- §8 撤 crowd-api-backends.yaml → Task 6 ✓
- §8 helm crowd-api 单实例连所有存储 → Task 8（已就绪，确认）✓
- §8 生成器 admin API Service/Deployment → Task 7 ✓

**Placeholder scan：** Task 7 Step 2 的 initContainer 修复标注"按 CI 镜像策略定"——这是真实的部署依赖（生成器镜像如何含脚本），给了 ConfigMap/git clone/专用镜像三种最小方案，非占位，执行时对齐 `.gitlab-ci.yml`。其余步骤代码完整。

**Type consistency：** admin API 端点（/start /stop /status /config）与 Plan 2 Task 7 前端 `api/generator.js` 调用一致；X-Student-Id header 名与 Plan 1/2 一致；`realtime-generator-svc:9099` 与 Task 5 nginx `/generator/` 反代 + Plan 2 前端一致。

**Gap：** initContainer 脚本挂载是已知 broken 点（agent 报告确认原 initContainer 只 echo 占位），本 plan 标注为必须修复但具体镜像方案依赖 CI 策略。部署类任务无单测，靠 kubectl/curl 验证。

## Execution Handoff

Plan 3 complete，保存 `docs/superpowers/plans/2026-06-28-plan3-generator-deploy.md`。

**三个 plan 全部就绪：**
- Plan 1（后端核心，10 任务）
- Plan 2（前端，7 任务）
- Plan 3（生成器 + 部署，8 任务）

执行顺序建议：Plan 1（后端基础）→ Plan 3 Task 1-4（生成器，可并行前端）→ Plan 2（前端）→ Plan 3 Task 5-8（部署，最后，需前三者就绪）。执行方式选 Subagent-Driven 或 Inline。
