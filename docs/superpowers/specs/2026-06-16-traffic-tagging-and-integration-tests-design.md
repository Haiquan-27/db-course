# 流量染色 + 集成测试设计

**日期**: 2026-06-16
**作者**: brainstorming session (用户 + Claude)
**关联**: 基于 review 修复 (`fix/remaining-issues` 分支已 merge 到 master `f194a532`) 后的增量需求

---

## 1. 背景与目标

`db-course` 是教学型大数据实验系统，核心教学价值是让学生对比 **12 种存储/计算中间件** 在同一查询下的性能差异。现有 `BenchmarkController` 已经支持跑全量 backend 对比，但缺少两个关键能力：

1. **聚焦单 backend 压测** — 学生想"反复打 hbase 100 次看 P95 稳不稳定"做不到，只能跑全量对比
2. **真后端测试覆盖** — 现有集成测试用 H2 mock，HBase row-key bug、Cypher 注入、Mongo schema 这类问题抓不到

本设计新增两个独立但互补的能力：**流量染色压测** 和 **Testcontainers 集成测试**。

---

## 2. 流量染色 — `POST /api/benchmark/stress`

### 2.1 目标

让学生通过 HTTP header 指定单个 backend，对其跑 N 次相同查询，输出延迟统计 (P50/P95/P99/min/max/avg/stddev)，写入 `BenchmarkHistory` 表用于回看。

### 2.2 请求契约

```http
POST /api/benchmark/stress
Header: X-Storage-Backend: crowd-hbase
Content-Type: application/json

{
  "crowd_id": "crowd_cuisine_hotpot_20260615_a1b2",
  "user_id": "u_12345",
  "iterations": 100
}
```

- `crowd_id` — 必填，`crowd-*` / `graph-*` / `ad-*` 系列用
- `user_id` — `rec-*` 系列必填，其他可空
- `iterations` — 默认 10，范围 `[1, 1000]`，超界返回 400

### 2.3 Backend 白名单

header 值采用 `<service>-<backend>` 前缀格式，前缀决定走哪个 Service 接口：

| Header 值 | Service 接口 | Impl 类 | 入参使用 |
|---|---|---|---|
| `crowd-hbase` | `CrowdQueryService` | `CrowdQueryServiceHBaseImpl` | crowd_id |
| `crowd-mysql` | `CrowdQueryService` | `CrowdQueryServiceMysqlImpl` | crowd_id |
| `rec-hbase` | `RecQueryService` | `RecQueryServiceHBaseImpl` | user_id |
| `rec-mysql` | `RecQueryService` | `RecQueryServiceMysqlImpl` | user_id |
| `graph-neo4j` | `GraphQueryService` | `GraphQueryServiceNeo4jImpl` | crowd_id |
| `graph-mysql` | `GraphQueryService` | `GraphQueryServiceMysqlImpl` | crowd_id |
| `ad-mongo` | `AdCreativeReadService` | `AdCreativeReadServiceMongoImpl` | crowd_id (作为 ad_id) |
| `ad-mysql-json` | `AdCreativeReadService` | `AdCreativeReadServiceMysqlImpl` | crowd_id (作为 ad_id) |

未知 backend → `400 + ApiResponse.fail("Unknown backend. Valid: crowd-hbase, crowd-mysql, ...")`

### 2.4 实现组件

**新文件**
- `db-course-common/.../dto/BenchmarkStressRequest.java` — DTO, 字段 `backend`, `crowdId`, `userId`, `iterations`
- `db-course-common/.../dto/BenchmarkStressResult.java` — DTO, 字段 `backend`, `iterations`, `errors`, `p50`, `p95`, `p99`, `min`, `max`, `avg`, `stddev`, `latencyHistogram`(分桶)
- `db-course-crowd/.../service/BenchmarkStressService.java` — 接口
- `db-course-crowd/.../service/impl/BenchmarkStressServiceImpl.java` — 实现

**修改文件**
- `db-course-crowd/.../controller/BenchmarkController.java` — 加 `@PostMapping("/stress")`，注入 4 个 `Map<String, XService>` 按 bean 名索引（避免每次 `getBeansOfType`）
- `db-course-crowd/.../monitor/CrowdMetrics.java` — 加 `recordStressTest(String backend, long latencyMs)` Counter+Timer

**Bean 名约定**（决定 `Map<String, XService>` 的 key）

各 Service 实现类用 `@Service("crowd-hbase")` 这种自定义 bean 名，而不是默认的类名首字母小写：

```java
@Service("crowd-hbase")
@Profile("hbase")
public class CrowdQueryServiceHBaseImpl implements CrowdQueryService { ... }
```

染色 header 直接当 bean 名 key 查 map。

### 2.5 执行流程

```java
public BenchmarkStressResult run(BenchmarkStressRequest req) {
    // 1. Validate backend exists in one of the 4 maps
    // 2. Pick the right service map + param shape by prefix
    // 3. Warmup 1 call (not counted)
    // 4. for (i < iterations) { measure, collect, on-err errors++ }
    // 5. Compute p50/p95/p99/... via percentile(long[], double)
    // 6. Save BenchmarkHistory row (backend, iterations, avgMs, p95Ms, ...)
    // 7. CrowdMetrics.recordStressTest(backend, latency)
    // 8. Return result
}
```

- 同步执行（请求线程），`iterations ≤ 1000` 总耗时通常 < 5s（HBase 单次 < 50ms × 1000 = 50s 上限，给前端 60s 超时）
- 失败的请求计入 `errors` 字段，不中断循环
- 每次延迟用 `System.nanoTime()` 测，转 ms 时 `/ 1_000_000`

### 2.6 监控

`CrowdMetrics.recordStressTest`：
- `Counter.builder("benchmark.stress.total").tag("backend", backend).register(meterRegistry).increment()` 每次循环 +1
- `Timer.builder("benchmark.stress.latency").tag("backend", backend).register(meterRegistry).record(latency, MS)` 记录延迟分布

⚠️ 严格遵守既有审计报告 P0#5 的教训：**只把 backend 名作为 tag（8 种固定枚举值），不要把 crowd_id/user_id 作为 tag**（高 cardinality）。

### 2.7 前端

`db-course-crowd-frontend/src/views/BenchmarkStress.vue` — 新页：
- 表单：backend 下拉（8 选项）+ iterations input + crowd_id/user_id 输入
- 提交后展示结果卡片：P50/P95/P99 大字号 + 完整 stats 表
- 复用现有 axios `request` 实例（自动带 token）
- 路由 `/benchmark/stress`，左侧菜单"压测染色"新增条目

---

## 3. 集成测试 — 三层

### 3.1 Layer 1: E2E 用户旅程（dining 模块）

**文件**: `db-course-dining/src/test/java/com/db/course/dining/DiningE2EJourneyTest.java`

**环境**: H2 in-memory + MockMvc + `@ActiveProfiles("test")`（复用现有 test profile）

**测试链路**:
```
1. POST /api/v1/auth/register           → 拿到 token + userId
2. POST /api/v1/auth/login              → 验证密码校验路径
3. GET  /api/v1/restaurants/recommendations?user_id=xxx → 验证 crowd API 调用（mock restTemplate 返回伪 recs）
4. GET  /api/v1/restaurants/{id}/menu   → 拿菜单数据
5. POST /api/v1/orders                  → 创建订单
6. GET  /api/v1/orders/{id}             → 验证 detail + status=pending
7. POST /api/v1/orders/{id}/pay         → 验证支付成功路径（重点：测试刚修的 Redis token 校验）
8. PUT  /api/v1/orders/{id}/status      → cooking → delivering → completed
9. POST /api/v1/orders/{id}/refund      → 验证退款
10. JdbcTemplate 查 t_order/t_track_event → 落库数据完整性
```

**Mock 策略**:
- `RestaurantService` 整个接口用 `@MockBean` 替换（构造注入下不能直接 mock final `restTemplate` 字段），让 `getRecommendations` 返回伪数据。E2E 焦点在 order/auth/track 数据流，不在 recommendation 内容
- `StringRedisTemplate` 用现有 `application-test.yml` 已 mock 的 `RedisConnectionFactory`
- `SnowflakeIdGenerator` 用真实 bean（顺序 ID 不影响断言）

**断言重点**:
- 每步 HTTP 2xx
- 业务状态机推进正确
- t_order 落库的实际金额 / status / pay_time
- t_track_event 关键埋点（login、order、pay）写入了

### 3.2 Layer 2: Testcontainers 真后端测试（crowd 模块）

**目录**: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/`

**测试类**:

| 类 | 启动容器 | 验证 |
|---|---|---|
| `CrowdQueryMysqlTCTest` | `MySQLContainer(8.0)` | `CrowdQueryServiceMysqlImpl` 翻页、status filter |
| `GraphQueryNeo4jTCTest` | `Neo4jContainer(5)` | `GraphQueryServiceNeo4jImpl` expand N 度、白名单校验 |
| `AdReadMongoTCTest` | `MongoDBContainer(7)` | `AdCreativeReadServiceMongoImpl` 读 creative、field projection |
| `RecommendControllerTCTest` | `MySQLContainer(8.0)` | 新增 `/api/rec/{userId}` endpoint 全路径 |
| `BenchmarkStressTCTest` | `MySQLContainer(8.0)` | **新增染色 endpoint**：跑 crowd-mysql + rec-mysql，验证 P50/P95 计算 |

**Testcontainers 配置**:
```java
@Testcontainers
@SpringBootTest(webEnvironment = RANDOM_PORT)
@ActiveProfiles({"mysql", "test"})  // 激活对应 backend + test profile
@Tag("testcontainers")
class CrowdQueryMysqlTCTest {
    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0")
        .withDatabaseName("crowd_test")
        .withInitScript("schema-mysql.sql");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", mysql::getJdbcUrl);
        r.add("spring.datasource.username", mysql::getUsername);
        r.add("spring.datasource.password", mysql::getPassword);
    }
}
```

**Schema 文件**:
- `schema-mysql.sql` — 已有 `schema.sql`，需扩展 ads_als_rec 表（ALS 新增的）
- `schema-neo4j.cypher` — 新建，初始化图节点和关系
- `schema-mongo.js` — 新建，初始化 ad_creatives 集合的样本文档

**为什么不要 HBase**:
- testcontainers-hbase 维护不活跃、启动慢（30s+）、依赖 Hadoop native lib
- HBase 测试改用 H2 模式 + Mockito mock `Connection`/`Table`，验证 row-key 构造和 Get 参数构造即可

### 3.3 Layer 3: 现有 H2 测试

不动。继续在 `build` stage 跑。包括 `OrderApiIntegrationTest`、`AuthApiIntegrationTest`、`CrowdQueryIntegrationTest`、`GraphExpandIntegrationTest`、`BenchmarkIntegrationTest`、`StorageProfileSwitchingTest` 等已有 9 个类。

---

## 4. CI 集成

### 4.1 现有 stages（保留）
- `build` — Maven package + npm build
- `package` — Kaniko 镜像构建
- `deploy` — kubectl 滚动更新（manual）
- `docs` — GitLab Pages

### 4.2 新增 stage `integration-test`

```yaml
integration-test:
  stage: integration-test
  image: $MAVEN_IMAGE
  needs: ["backend-build"]
  services:
    - name: docker:dind
      alias: docker
  variables:
    DOCKER_HOST: tcp://docker:2375
    DOCKER_TLS_CERTDIR: ""
  script:
    - mvn -B $MAVEN_CLI_OPTS verify
        -pl db-course-dining,db-course-crowd
        -DfailIfNoTests=false
        -Dgroups=testcontainers
        -DexcludedGroups=
  rules:
    - if: $CI_MERGE_REQUEST_IID
      when: on_success
    - if: $CI_COMMIT_BRANCH == "master"
      when: manual
  allow_failure: true
  timeout: 15m
```

**关键设计**:
- 用 JUnit 5 `@Tag("testcontainers")` 区分，`mvn -Dgroups=` 控制激活
- H2 测试不打 tag，永远跑（build stage 也跑一次 + integration-test stage 再跑一次，但 cache 后第二次快）
- **MR 自动跑**（验证 PR 质量）+ **master 手动跑**（避免每次 push master 都启容器）
- `allow_failure: true` — 测试基础设施脆弱（testcontainers 网络、镜像拉取）不应阻塞 pipeline
- `docker:dind` 服务让 Maven 能拉取 testcontainers 镜像

### 4.3 GitLab Runner 要求

需要 runner 支持 docker-in-docker。如果现有 runner 不支持：
- 选项 A：用 shell executor + mount docker socket
- 选项 B：用专门的 kubernetes executor runner + dind sidecar
- 选项 C：fallback 到只跑 MySQL（最常用），Neo4j/Mongo 留 manual job

需要在部署前确认 runner 能力。`b397b84` 这个 commit 提到 GitLab runner 已配置（pipeline 跑成功），但 DinD 是否支持需要实测。

---

## 5. 改动文件清单

### 新增
- `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressRequest.java`
- `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressResult.java`
- `db-course-crowd/src/main/java/com/db/course/crowd/service/BenchmarkStressService.java`
- `db-course-crowd/src/main/java/com/db/course/crowd/service/impl/BenchmarkStressServiceImpl.java`
- `db-course-dining/src/test/java/com/db/course/dining/DiningE2EJourneyTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/CrowdQueryMysqlTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/GraphQueryNeo4jTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/AdReadMongoTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/RecommendControllerTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/BenchmarkStressTCTest.java`
- `db-course-crowd/src/test/resources/schema-neo4j.cypher`
- `db-course-crowd/src/test/resources/schema-mongo.js`
- `db-course-crowd-frontend/src/views/BenchmarkStress.vue`
- `db-course-crowd-frontend/src/api/benchmark.js` (扩展)

### 修改
- `db-course-crowd/src/main/java/com/db/course/crowd/controller/BenchmarkController.java` — 加 `/stress` endpoint + 注入 Maps
- `db-course-crowd/src/main/java/com/db/course/crowd/monitor/CrowdMetrics.java` — 加 `recordStressTest`
- 各 Service 实现类 — 加 `@Service("crowd-hbase")` 等自定义 bean 名（8 处）
- `db-course-crowd/pom.xml` — testcontainers BOM + mysql/neo4j/mongodb/testcontainers 依赖
- `db-course-dining/pom.xml` — testcontainers BOM (只给 E2E Test 用，实际 E2E 用 H2 但 pom 引入方便后续扩展)
- `.gitlab-ci.yml` — 新增 `integration-test` stage
- `db-course-crowd-frontend/src/router/index.js` — 加 `/benchmark/stress` 路由
- `db-course-crowd-frontend/src/layout/MainLayout.vue`（或对应组件）— 加菜单条目

---

## 6. 测试与验证

### 流量染色验证
- 单元测试 `BenchmarkStressServiceImplTest`（H2）：mock Service map，验证 P50/P95 计算、错误处理、iterations 边界
- Testcontainers 测试 `BenchmarkStressTCTest`：跑 crowd-mysql + rec-mysql 100 次，断言 P50 在合理范围（< 100ms）
- 前端手动验证：发起请求，看 P50/P95 大字展示

### 集成测试验证
- E2E：`mvn test -pl db-course-dining -Dtest=DiningE2EJourneyTest`
- Testcontainers：`mvn verify -pl db-course-crowd -Dgroups=testcontainers`
- CI pipeline 690 风格：build → integration-test（MR auto）→ package → deploy

---

## 7. 风险与权衡

| 风险 | 缓解 |
|---|---|
| CI runner 不支持 DinD | 第一阶段只跑 MySQL；Neo4j/Mongo 留 manual job；测试用 `@DisabledIfEnvironmentVariable` 跳过 |
| Testcontainers 启动慢（每次 1-2 min） | 用 `@Container static` 共享容器；MR-only 触发，push 不跑 |
| bean 名硬编码与 `@Profile` 冲突 | 测试时多 profile 激活，按 bean 名选中，`@Profile` 仍生效做装配过滤 |
| P95/P99 计算对小样本不稳定 | iterations < 20 时给 warning 提示统计意义不足 |
| 前端 axios 默认 15s 超时不够 | 该接口单独设 60s 超时 |

---

## 8. 后续扩展（YAGNI，本期不做）

- WebSocket 实时压测进度推送
- 跨 backend 自动对比（A vs B 跑相同 iterations 输出差异报告）
- 历史趋势图（BenchmarkHistory 表已有数据，前端做时间序列图）
- ALS 模型 A/B 测试（不同 model_version 分桶）

这些都是后续可以加的，但本期 spec 不包含。
