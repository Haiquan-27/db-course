# 点餐前端顶栏 studentId 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** dining-frontend 顶栏填学生 ID（锁定 60s），让推荐/广告经 dining-api 透传 `X-Student-Id` 到 crowd-api，按学生读 `db_course_crowd_<id>`。

**Architecture:** `StorageContext`（common）已支持 `studentId` 字段，dining-api 只需在 `StorageContextInterceptor` 读入 + `CrowdHeaderPropagator` 出站透传。前端新建 `studentId` store（含 lockUntil 时间戳）+ `StudentIdInput.vue`（顶栏，锁定倒计时）+ `request.js` 注入。track 不带学生 ID（公共 kafka topic）。

**Tech Stack:** Java 17 / Spring Boot 3 / JUnit 5 + Mockito；Vue 3 + Element Plus + Pinia。

## Global Constraints

- 学生 ID 校验 `^[a-z0-9_-]{1,64}$`（与 crowd-frontend 一致）。
- 锁定 60s：`lockUntil = Date.now() + 60000`，存 localStorage，**刷新继续锁**（按时间戳算真实剩余）。
- 锁定 = input 完全 disabled（不可改不可清空），先来先得；锁定期间 id 仍生效（流量仍带）。
- `request.js` 注 `X-Student-Id`（**非空才注**）；`DineTracker`（main.js）**不注**（track 公共）。
- 留空 / 清空 → 不注 → crowd-api 走公共默认 → 老师表 `db_course_crowd`（向后兼容）。
- dining-api 自身不消费 `studentId`（只透传，同 crowd/graph/ad 维度）。
- `StorageContext`（common）**已支持 studentId，本计划不改 common**。

---

## File Structure

| 文件 | 责任 | 新/改 |
|---|---|---|
| `db-course-dining/src/main/java/com/db/course/dining/interceptor/StorageContextInterceptor.java` | 读入站 `X-Student-Id` 存 StorageContext | MODIFY |
| `db-course-dining/src/main/java/com/db/course/dining/config/CrowdHeaderPropagator.java` | 出站透传 `X-Student-Id` 给 crowd-api | MODIFY |
| `db-course-dining/src/test/java/com/db/course/dining/config/CrowdHeaderPropagatorTest.java` | Propagator 透传单测 | NEW |
| `db-course-dining-frontend/src/stores/studentId.js` | id + lockUntil，localStorage，校验 | NEW |
| `db-course-dining-frontend/src/components/StudentIdInput.vue` | 顶栏输入 + 锁定倒计时 | NEW |
| `db-course-dining-frontend/src/App.vue` | 顶栏挂 `<StudentIdInput />` | MODIFY |
| `db-course-dining-frontend/src/api/request.js` | 注 `X-Student-Id`（非空才注） | MODIFY |

---

## Task 1: dining-api 透传 X-Student-Id（+ JUnit 单测，TDD）

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/interceptor/StorageContextInterceptor.java`
- Modify: `db-course-dining/src/main/java/com/db/course/dining/config/CrowdHeaderPropagator.java`
- Create: `db-course-dining/src/test/java/com/db/course/dining/config/CrowdHeaderPropagatorTest.java`

**Interfaces:**
- Consumes: `StorageContext.getStudentId()` / `setStudentId(String)`（common 已提供，**不改 common**）
- Produces: dining-api 出站到 crowd-api 的请求带 `X-Student-Id`（当且仅当入站带且非空）

- [ ] **Step 1: 写失败测试** — 创建 `CrowdHeaderPropagatorTest.java`：

```java
package com.db.course.dining.config;

import com.db.course.common.config.StorageContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpResponse;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class CrowdHeaderPropagatorTest {

    private final CrowdHeaderPropagator propagator = new CrowdHeaderPropagator();

    @AfterEach
    void cleanup() { StorageContext.clear(); }

    @Test
    void propagatesStudentId_whenSet() throws Exception {
        StorageContext.setStudentId("t01");
        HttpRequest req = stubRequest();
        ClientHttpRequestExecution exec = (r, b) -> mock(ClientHttpResponse.class);

        propagator.intercept(req, new byte[0], exec);

        assertThat(req.getHeaders().getFirst("X-Student-Id")).isEqualTo("t01");
    }

    @Test
    void doesNotSetStudentId_whenNull() throws Exception {
        // studentId 未 set → getStudentId() 返回 null
        HttpRequest req = stubRequest();
        ClientHttpRequestExecution exec = (r, b) -> mock(ClientHttpResponse.class);

        propagator.intercept(req, new byte[0], exec);

        assertThat(req.getHeaders().getFirst("X-Student-Id")).isNull();
    }

    private HttpRequest stubRequest() throws Exception {
        HttpRequest req = mock(HttpRequest.class);
        when(req.getURI()).thenReturn(new URI("http://mock"));
        when(req.getHeaders()).thenReturn(new HttpHeaders());
        return req;
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `mvn test -pl db-course-dining -Dtest=CrowdHeaderPropagatorTest`
Expected: FAIL — `doesNotSetStudentId` 通过（现状就不 set），但 `propagatesStudentId` FAIL（期望 `t01`，实际 `null`，因为 Propagator 还没透传 studentId）。

- [ ] **Step 3: 改 Propagator 透传 studentId** — `CrowdHeaderPropagator.java` 的 `intercept` 方法，在 set ad 之后加：

```java
        String c = StorageContext.getCrowdBackend();
        String g = StorageContext.getGraphBackend();
        String a = StorageContext.getAdBackend();
        String sid = StorageContext.getStudentId();   // ← 新增
        if (c != null) req.getHeaders().set("X-Crowd-Backend", c);
        if (g != null) req.getHeaders().set("X-Graph-Backend", g);
        if (a != null) req.getHeaders().set("X-Ad-Backend", a);
        if (sid != null) req.getHeaders().set("X-Student-Id", sid);   // ← 新增
        return exec.execute(req, body);
```

- [ ] **Step 4: 改 Interceptor 读 X-Student-Id** — `StorageContextInterceptor.java` 的 `preHandle`，在 set ad 之后加：

```java
        StorageContext.setCrowdBackend(request.getHeader("X-Crowd-Backend"));
        StorageContext.setGraphBackend(request.getHeader("X-Graph-Backend"));
        StorageContext.setAdBackend(request.getHeader("X-Ad-Backend"));
        StorageContext.setStudentId(request.getHeader("X-Student-Id"));   // ← 新增
        StorageContext.startTimer();
```

- [ ] **Step 5: 跑测试确认通过**

Run: `mvn test -pl db-course-dining -Dtest=CrowdHeaderPropagatorTest`
Expected: PASS — 2 tests, 0 failures

- [ ] **Step 6: 跑 dining 模块编译确认无回归**

Run: `mvn clean compile -pl db-course-dining -DskipTests -q`
Expected: BUILD SUCCESS

- [ ] **Step 7: Commit**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/interceptor/StorageContextInterceptor.java \
        db-course-dining/src/main/java/com/db/course/dining/config/CrowdHeaderPropagator.java \
        db-course-dining/src/test/java/com/db/course/dining/config/CrowdHeaderPropagatorTest.java
git commit -m "feat(dining-api): 透传 X-Student-Id 给 crowd-api（Interceptor 读 + Propagator 出站）"
```

---

## Task 2: 前端 studentId store + request.js 注入

**Files:**
- Create: `db-course-dining-frontend/src/stores/studentId.js`
- Modify: `db-course-dining-frontend/src/api/request.js`

**Interfaces:**
- Produces: `useStudentIdStore()` 暴露 `id`（ref string）、`lockUntil`（ref ms 时间戳，0=未锁）、`hasId`、`set(value)->bool`、`clear()`；`request.js` 注入 `X-Student-Id`（id 非空时）。

- [ ] **Step 1: 新建 studentId store** — 创建 `db-course-dining-frontend/src/stores/studentId.js`：

```js
import { defineStore } from 'pinia'
import { ref, computed } from 'vue'

/**
 * dining-frontend 学生 ID（顶栏输入，按学生访问 crowd 推荐/广告）。
 *
 * 复用 crowd-frontend 的 studentId 模式 + 锁定机制：
 *  - 填写（非空 + 校验）后锁定 60s（lockUntil=now+60000，存 localStorage）
 *  - 锁定期间组件层 input disabled（不可改不可清空），先来先得
 *  - 刷新页面按 lockUntil 时间戳继续锁
 *  - 留空/清空 → 不注 X-Student-Id → crowd-api 走公共默认（老师表）
 *
 * store 只存 id + lockUntil；锁定/倒计时的 reactivity 由组件用 setInterval 驱动。
 */
const STORAGE_KEY_ID = 'dine:student-id'
const STORAGE_KEY_LOCK = 'dine:student-id-lock'
const ID_PATTERN = /^[a-z0-9_-]{1,64}$/
const LOCK_MS = 60_000

function loadId() {
  try {
    const v = localStorage.getItem(STORAGE_KEY_ID)
    if (v && ID_PATTERN.test(v)) return v
  } catch (e) {}
  return ''
}
function loadLockUntil() {
  try {
    const v = parseInt(localStorage.getItem(STORAGE_KEY_LOCK) || '0', 10)
    return Number.isFinite(v) ? v : 0
  } catch (e) {}
  return 0
}

export const useStudentIdStore = defineStore('studentId', () => {
  const id = ref(loadId())
  const lockUntil = ref(loadLockUntil())
  const hasId = computed(() => !!id.value)

  function persist() {
    try {
      if (id.value) localStorage.setItem(STORAGE_KEY_ID, id.value)
      else localStorage.removeItem(STORAGE_KEY_ID)
      localStorage.setItem(STORAGE_KEY_LOCK, String(lockUntil.value))
    } catch (e) {}
  }

  /** 设置学生 ID。非空 + 校验通过 → 触发锁定 60s。返回是否成功。 */
  function set(value) {
    const trimmed = (value || '').trim()
    if (trimmed && !ID_PATTERN.test(trimmed)) {
      console.warn('[studentId] invalid id (need ^[a-z0-9_-]+$):', trimmed)
      return false
    }
    id.value = trimmed
    lockUntil.value = trimmed ? Date.now() + LOCK_MS : 0   // 填写触发锁；清空不锁
    persist()
    return true
  }

  /** 清空（仅组件层在解锁后调用）。 */
  function clear() {
    id.value = ''
    lockUntil.value = 0
    persist()
  }

  return { id, lockUntil, hasId, set, clear }
})
```

- [ ] **Step 2: request.js 注入 X-Student-Id** — 修改 `db-course-dining-frontend/src/api/request.js` 的请求拦截器，在注入 4 维 header 之后加（import + 注入）。

文件顶部 import 区加：
```js
import { useStudentIdStore } from '@/stores/studentId'
```

请求拦截器（现有注入 X-Dining-Cache 等的代码块之后）加：
```js
      const sid = useStudentIdStore().id
      if (sid) config.headers['X-Student-Id'] = sid
```

完整拦截器形态（参考）：
```js
request.interceptors.request.use(
  (config) => {
    const token = localStorage.getItem('dining_token')
    if (token) config.headers['Authorization'] = `Bearer ${token}`
    const s = useStorageConfigStore().session
    if (s) {
      config.headers['X-Dining-Cache']  = s.dining
      config.headers['X-Crowd-Backend'] = s.crowd
      config.headers['X-Graph-Backend'] = s.graph
      config.headers['X-Ad-Backend']    = s.ad
    }
    const sid = useStudentIdStore().id
    if (sid) config.headers['X-Student-Id'] = sid
    return config
  },
  (error) => Promise.reject(error)
)
```

- [ ] **Step 3: 验证语法**

Run: `cd db-course-dining-frontend && node --check src/stores/studentId.js && node --check src/api/request.js`
Expected: 无输出（语法 OK）。注意 ESM `node --check` 可能不识别 import —— 若报 import 错，改用 `node -e "import('./src/stores/studentId.js').catch(e=>console.log('parse:',e.message))"` 仅确认能 parse（路径解析错可忽略，只看语法）。

- [ ] **Step 4: Commit**

```bash
git add db-course-dining-frontend/src/stores/studentId.js db-course-dining-frontend/src/api/request.js
git commit -m "feat(dining-fe): studentId store（含 60s 锁定）+ request.js 注入 X-Student-Id"
```

---

## Task 3: StudentIdInput.vue 组件 + App.vue 顶栏挂载

**Files:**
- Create: `db-course-dining-frontend/src/components/StudentIdInput.vue`
- Modify: `db-course-dining-frontend/src/App.vue`

**Interfaces:**
- Consumes: `useStudentIdStore()`（Task 2）
- Produces: 顶栏渲染学生 ID 输入 + 锁定倒计时；填写触发 store.set + 锁定

- [ ] **Step 1: 新建 StudentIdInput.vue** — 创建 `db-course-dining-frontend/src/components/StudentIdInput.vue`：

```vue
<!-- components/StudentIdInput.vue -->
<template>
  <div class="student-id-area">
    <el-icon><User /></el-icon>
    <span class="dim-label">我的ID</span>
    <el-input
      v-model="localId"
      size="small"
      placeholder="如 t01"
      class="student-id-input"
      :disabled="locked"
      @change="onChange"
    />
    <span v-if="locked" class="lock-badge">🔒 {{ remainingSec }}s</span>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, onUnmounted } from 'vue'
import { User } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import { useStudentIdStore } from '@/stores/studentId'

const store = useStudentIdStore()
const localId = ref(store.id)   // 本地编辑缓冲（锁定时不绑 store.id，避免直接改）
const now = ref(Date.now())
let timer = null

// 锁定/倒计时依赖 now（setInterval 驱动 reactivity）
const locked = computed(() => now.value < store.lockUntil)
const remainingSec = computed(() =>
  locked.value ? Math.max(0, Math.ceil((store.lockUntil - now.value) / 1000)) : 0)

function onChange() {
  // store.set 处理校验 + 锁定；失败回退本地值
  if (store.set(localId.value)) {
    localId.value = store.id
    if (store.id) ElMessage.success(`已设为学生 ${store.id}（锁定 60s）`)
  } else {
    localId.value = store.id   // 校验失败回退
    ElMessage.error('ID 非法（需 ^[a-z0-9_-]+$）')
  }
}

onMounted(() => { timer = setInterval(() => { now.value = Date.now() }, 1000) })
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.student-id-area { display: flex; align-items: center; gap: 4px; }
.dim-label { color: #606266; font-size: 13px; }
.student-id-input { width: 110px; }
.lock-badge { font-size: 12px; color: #e6a23c; white-space: nowrap; }
</style>
```

- [ ] **Step 2: App.vue 顶栏挂载** — 修改 `db-course-dining-frontend/src/App.vue`，在 `<div class="backend-switcher-area">...</div>` 之后加：

```html
        <div class="backend-switcher-area">
          <DiningBackendSwitcher />
        </div>
        <div class="student-id-wrap">
          <StudentIdInput />
        </div>
```

并在 `<script setup>` 的 import 区（`import DiningBackendSwitcher` 旁）加：
```js
import StudentIdInput from '@/components/StudentIdInput.vue'
```

- [ ] **Step 3: 前端构建验证**

Run: `cd db-course-dining-frontend && npm run build`
Expected: build 成功，无 Vue 编译错误。（若 ERESOLVE，先 `npm install --legacy-peer-deps`。）

- [ ] **Step 4: Commit**

```bash
git add db-course-dining-frontend/src/components/StudentIdInput.vue db-course-dining-frontend/src/App.vue
git commit -m "feat(dining-fe): 顶栏 StudentIdInput 组件（60s 锁定倒计时）"
```

---

## Task 4: 端到端验证（部署 + 浏览器）

> 不写新代码。需部署到集群（dining-api + dining-frontend 镜像重建 + rollout）。

**Files:** 无

- [ ] **Step 1: 合并 + CI package**

合并 `docs/spec-dining-student-id` → master（MR 或直接合并）。master CI 自动 build + package（`dining-api-image` + `dining-frontend-image`），等 pipeline 状态 `manual`（package 完成）。

- [ ] **Step 2: deploy**

```bash
export KUBECONFIG=/home/xmg333/db-course/teacher.yaml
SHA=<merge commit short sha>
kubectl -n bigdata-infra-mxk set image deployment/dining-api dining-api=harbor.bbt.sspu.edu.cn/sspu/dining-api:$SHA
kubectl -n bigdata-infra-mxk set image deployment/dining-frontend dining-frontend=harbor.bbt.sspu.edu.cn/sspu/dining-frontend:$SHA
kubectl -n bigdata-infra-mxk rollout status deployment/dining-api --timeout=180s
kubectl -n bigdata-infra-mxk rollout status deployment/dining-frontend --timeout=180s
```
确认 pod imageID = 新 digest。

- [ ] **Step 3: 浏览器验证（playwright http 或人工）**

打开 `http://test2.bbt.sspu.edu.cn/`（或对应 dining-frontend ingress）：
- 顶栏出现「我的ID」输入（DiningBackendSwitcher 旁）
- 填 `t01` → 提示「已设为学生 t01（锁定 60s）」→ input disabled + 显示 `🔒 60s` 倒计时
- 刷新页面 → 继续锁剩余时间（如 `🔒 48s`）
- 锁定期间推荐/广告读 `db_course_crowd_student01`（crowd-api 日志或返回数据确认）
- 60s 后 input 自动 enable，可改/清空
- 清空 → 推荐回老师表 `db_course_crowd`
- 填 `T01!`（大写+符号）→ 拒绝并提示

- [ ] **Step 4: 后端透传确认（curl）**

```bash
# 带 X-Student-Id 打 dining-api 推荐 → crowd-api 应收到 X-Student-Id: t01
curl -s "http://test2.bbt.sspu.edu.cn/api/v1/restaurants/recommendations?city=&limit=3" \
  -H "X-Student-Id: t01" | python3 -m json.tool | head
# （crowd-api 日志确认查询 db_course_crowd_student01）
```

- [ ] **Step 5: 全部通过后合并/收尾**

---

## Self-Review

**1. Spec coverage**：
- §3.1 UI（顶栏输入 + 锁定倒计时）→ Task 3 ✓
- §3.2 studentId store（id + lockUntil + 校验 + localStorage）→ Task 2 ✓
- §3.3 header 注入（request.js 注，DineTracker 不注）→ Task 2（注 X-Student-Id）✓；DineTracker 不注 = 不动 main.js ✓（main.js 不在改动清单）
- §3.4 dining-api 透传（Interceptor 读 + Propagator 出站）→ Task 1 ✓；StorageContext 已支持（不改 common）✓
- §3.5 留空=老师表 → request.js 非空才注 ✓
- §3.6 锁定语义（完全 disabled + 刷新继续锁 + 先来先得）→ Task 2 store（lockUntil 时间戳）+ Task 3 组件（disabled + setInterval 倒计时）✓
- §5 验证（JUnit + 前端手动 + 端到端）→ Task 1 JUnit + Task 4 端到端 ✓

**2. Placeholder scan**：无 TBD/TODO；每个 code step 含完整代码；命令含 expected output ✓

**3. Type consistency**：
- `StorageContext.getStudentId()/setStudentId(String)`（common 既有，Task 1 调用）—— 名字一致 ✓
- `useStudentIdStore()` 暴露 `id/lockUntil/hasId/set/clear`（Task 2 定义，Task 3 调用 `store.id/store.lockUntil/store.set`）—— 一致 ✓
- `X-Student-Id` header 名（Task 1 Interceptor 读 / Propagator set；Task 2 request.js 注）—— 全文一致 ✓
- `lockUntil` 语义（ms 时间戳，0=未锁，Task 2 store + Task 3 组件）—— 一致 ✓

**注意**：spec §6 原列「改 StorageContext.java」，实际 common 已支持 studentId（本计划不改 common）—— 这是 spec 写时的探查遗漏，plan 已修正，无需改 spec（实现按 plan 走，更省一个文件）。

无问题，计划可执行。
