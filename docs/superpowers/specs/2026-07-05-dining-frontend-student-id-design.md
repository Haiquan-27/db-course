# 点餐前端顶栏 studentId（按学生访问推荐）

> 设计日期：2026-07-05
> 范围：dining-frontend 顶栏 + dining-api header 透传
> 目标：点餐前端顶栏填学生 ID，让推荐/广告读该学生的 crowd 表（`db_course_crowd_<id>`），用于压测各学生自己算出来的表。

---

## 1. 背景与动机

当前点餐前端**不带 `X-Student-Id`**（公共演示路径，见 `architecture/frontend-backend-switch.md` §6）。推荐链路：

```
dining-frontend → dining-api /restaurants/recommendations → crowd-api /api/rec/{userId}
```

dining-api 的 `CrowdHeaderPropagator` 只透传 `X-Crowd-Backend/X-Graph-Backend/X-Ad-Backend` 三维，**不透传 `X-Student-Id`**；dining-frontend 也不注入。结果 crowd-api 永远走公共默认学生 → 老师无前缀表 `db_course_crowd`。

用户需要：在点餐前端压测**各学生自己算出来的表**，所以要让学生能在点餐前端指定 ID，使推荐/广告流量打到该学生的 crowd 表。

## 2. 目标 / 非目标

### 目标

1. dining-frontend 顶栏加**独立 studentId 输入**（不进守卫 `SelectBackend`）。
2. 填写后**锁定 60s**（完全 disabled，不可改不可清空）——公共环境先来先得，防冲突。
3. 推荐/广告（经 dining-api → crowd-api）按该学生 ID 读 `db_course_crowd_<id>`。
4. 留空 = 不注 `X-Student-Id` = 老师表（向后兼容默认公共演示）。

### 非目标（YAGNI）

- **track 不按学生**：埋点走公共 kafka topic，靠 consumer group 区分学生（用户确认）——`DineTracker` 不注 `X-Student-Id`。
- 学生 ID 不进守卫 4 维（dining/crowd/graph/ad）——顶栏独立。
- 不强制学生 ID（留空合法）。
- 点餐业务（餐厅/订单/菜单）读 dining 公共库，不受学生 ID 影响（架构底层）。

---

## 3. 设计

### 3.1 UI（新建 `StudentIdInput.vue`）

位置：dining-frontend 顶栏 `el-header`，`DiningBackendSwitcher` 旁。

```
未锁：[👤 我的ID: [t01______]        ]   可编辑
锁定：[👤 我的ID: [t01______] 🔒 58s]   disabled + 倒计时
```

- `el-input` + 锁定指示（🔒 + 剩余秒数）
- 填写非空 + 校验通过 → `set(id)` → 触发锁定 60s
- **锁定期间 input 完全 disabled**（不可改、不可清空）——先来先得
- 倒计时按真实剩余（读 `lockUntil` 时间戳），**刷新页面继续锁**（localStorage 存时间戳）
- 60s 后自动 enable，可改/清空

### 3.2 前端状态（新建 `studentId` store，复用 crowd 模式）

- `localStorage` 持久化 + 校验 `^[a-z0-9_-]{1,64}$`
- 字段：`id`（string）、`lockUntil`（ms 时间戳，0=未锁）
- `set(id)`：校验 → 存 `id` + `lockUntil = Date.now()+60000` → localStorage
- `clear()`：仅解锁后可用（组件层保证），清 `id` + `lockUntil=0`
- `load`：刷新后读 `id` + `lockUntil`，未到期继续锁

### 3.3 header 注入

- `db-course-dining-frontend/src/api/request.js`：请求拦截器注 `X-Student-Id = store.id`（**非空才注**）。
- `db-course-dining-frontend/src/main.js` 的 `DineTracker.setHeadersProvider`：**不注** `X-Student-Id`（track 公共）。

### 3.4 dining-api 透传（dining-api 自身不消费，只转发）

- `StorageContextInterceptor`：从入站请求读 `X-Student-Id` → `StorageContext.setStudentId(...)`（新增字段）。
- `CrowdHeaderPropagator`（出站 `ClientHttpRequestInterceptor`）：从 `StorageContext` 取 `studentId`，非空则 `req.getHeaders().set("X-Student-Id", studentId)`（新增一行，与现有 crowd/graph/ad 透传同款）。
- dining-api 业务逻辑不读 `studentId`（与 crowd/graph/ad 一样"只透传不消费"）。

### 3.5 留空 = 老师表（向后兼容）

不填学生 ID → request.js 不注 `X-Student-Id` → dining-api `StorageContext.studentId = null` → `CrowdHeaderPropagator` 不 set → crowd-api 收不到 → 走公共默认 → `db_course_crowd`（老师表）。**默认公共演示行为不变**。

### 3.6 锁定语义（先来先得）

- 锁定的是「**编辑**」（改 + 清空都禁），不是「**使用**」——锁定期间 `id` 仍生效，每请求仍带 `X-Student-Id` 打该学生表。
- `lockUntil` 存 localStorage：刷新页面、新开标签都按同一时间戳继续锁，防绕过。
- 公共演示环境（多人共用点餐前端）下，先填 ID 的人锁定 60s，期间他人无法改/清。

---

## 4. 数据流

```
顶栏 StudentIdInput → studentIdStore.set(id) → lockUntil=now+60s + localStorage
  → request.js 每业务请求注 X-Student-Id: <id>（非空才注）
    → dining-api StorageContextInterceptor 存 studentId
      → CrowdHeaderPropagator 出站透传 X-Student-Id 给 crowd-api
        → crowd-api /api/rec/{userId} 收 X-Student-Id → 路由 db_course_crowd_<id>

DineTracker（track）→ 不注 X-Student-Id → dining-api track 写公共 events.log → 公共 kafka topic
```

---

## 5. 验证

- **前端手动**：
  - 填 `t01` → 推荐/广告读 `db_course_crowd_student01`（crowd-api 日志或返回数据确认）
  - 锁定 60s 期间 input disabled，倒计时递减；刷新页面继续锁剩余时间
  - 解锁后清空 → 推荐回老师表 `db_course_crowd`
  - 填非法（`T01!` 大写+符号）→ 拒绝（校验 `^[a-z0-9_-]+$`）
- **后端 JUnit**：`CrowdHeaderPropagatorTest` 验证出站请求带 `X-Student-Id`（StorageContext 设 studentId → 透传；null → 不 set）。dining-api 已有 JUnit + Mockito 基建（Plan 1 ledger）。
- **端到端**：填 `t01` → crowd-api 日志确认查询 `db_course_crowd_student01` 的表。

---

## 6. 改动文件清单

| 文件 | 改动 |
|---|---|
| `db-course-dining-frontend/src/stores/studentId.js` (NEW) | id + lockUntil，localStorage，校验 |
| `db-course-dining-frontend/src/components/StudentIdInput.vue` (NEW) | 顶栏输入 + 锁定倒计时 |
| `db-course-dining-frontend/src/App.vue` | 顶栏挂 `<StudentIdInput />`（DiningBackendSwitcher 旁） |
| `db-course-dining-frontend/src/api/request.js` | 注入 `X-Student-Id`（非空才注） |
| `db-course-dining/src/.../StorageContext.java` | 加 `studentId` 字段 |
| `db-course-dining/src/.../StorageContextInterceptor.java` | 读 `X-Student-Id` 存入 |
| `db-course-dining/src/.../CrowdHeaderPropagator.java` | 出站透传 `X-Student-Id` |

---

## 7. 相关文档

- 前端后端切换 UI（点餐前端公共演示路径）：[`architecture/frontend-backend-switch.md`](../../architecture/frontend-backend-switch.md) §3/§6
- 原始设计（header 与隔离模型）：[`superpowers/specs/2026-06-27-dining-crowd-backend-switch-design.md`](./2026-06-27-dining-crowd-backend-switch-design.md)
