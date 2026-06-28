# 实验 6: 图扩展与 ALS 推荐（进阶）

> 难度: 进阶。前置: [实验 5 — 数据库对比主线](05-backend-compare.md)。
>
> 目标: 完成两段 pipeline 代码（图扩展 Cypher 关系模式、ALS 伪评分生成），在 DolphinScheduler 上运行 `graph-build` / `crowd-expand` / `als-rec` 三个 workflow，**实测 Neo4j 图遍历 vs MySQL 递归 CTE、ALS 推荐 HBase vs MySQL** 的延迟差异。

## 观察点

| # | 观察 | 期望 |
|---|------|------|
| 1 | `graph-build` 9 阶段日志 | 阶段 9 把所有边对称写入 `t_user_graph_edge`（CO_VISIT/CO_TASTE 双向各 1 行） |
| 2 | `crowd-expand` 扩展比 | depth=2 时扩展到种子人数 1.5–3 倍，受 `limit` 上限截断 |
| 3 | Neo4j vs MySQL 图扩展 | 用 DS `crowd-expand` workflow（`CrowdExpandProcedure`，读 HBase 种子→Cypher→写 HBase）计时：2 度扩展 Neo4j < 50ms，MySQL 递归 CTE 数百 ms；3–4 度 MySQL 量级崩盘 |
| 4 | ALS 推荐 HBase vs MySQL | 同一 `user_id` 两端返回相同 Top-N，延迟 HBase < MySQL（点查 vs 索引扫描） |

---

## 1. 背景与 I/O

两个作业都跑在 **YARN** 上（`10.100.1.114:8032`），jar 由 CI 自动打包、已上传 DolphinScheduler，学生**不打包、不部署**，只在 DS 上运行 workflow。完整流水线见 [`architecture/data-flow.md`](../architecture/data-flow.md)。

### 图扩展（`graph-build` + `crowd-expand`）

```
HBase (crowd_packet) ── 种子用户 ──┐
                                    ▼
Neo4j (User--CO_VISIT/CO_TASTE--User) ─ 图遍历 N 度 ── 扩展用户集合
                                    │
                                    ▼
HBase (crowd_packet) ← 新 crowd_id（标签 [\"graph_expanded\"]）
```

- 输入: 种子人群包（HBase）+ Neo4j 图谱
- 输出: 扩展后的人群包（HBase，新 `crowd_id`）
- 涉及源码:
  - `db-course-neo4j/.../job/GraphBuildJob.java` — 9 阶段建图（图源是 MySQL）
  - `db-course-neo4j/.../job/CrowdExpandProcedure.java` — 独立 Java main，**非** `@Procedure` 插件

### ALS 推荐（`als-rec`）

```
Hive ODS (track + order) ── 伪评分 ──┐
                                      ▼
HBase (crowd_packet) ─ 人群增强伪评分 ─ 合并 ── ALS.trainImplicit() ── Top-N 推荐
                                      │
              ┌───────────────────────┼───────────────────────┐
              ▼                       ▼                       ▼
      Hive ADS.ads_als_rec    HBase (als_rec, CF=rec)   MySQL ads_als_rec (回填)
```

- 输入: 用户-餐厅交互（伪评分）+ 人群包成员
- 输出: 每用户 Top-N 推荐写入三处（Hive / HBase / MySQL）

---

## 2. 你的代码任务

### 任务 A — 图扩展关系模式（`CrowdExpandProcedure`）

`CrowdExpandProcedure` 从 HBase 读种子用户，对每个种子跑一条 `driver.readTransaction` Cypher，把扩展结果写回 HBase。骨架已给出，**留一处空给你填**：根据 `expand_type` 拼接 Cypher 的可变长关系模式。

源码: `db-course-neo4j/src/main/java/com/db/course/neo4j/job/CrowdExpandProcedure.java`

```java
// CrowdExpandProcedure.java —— 每个种子用户一条 readTransaction
private List<String> expandSingleUser(String seedId, Set<String> seedSet,
                                      String relPattern, int remainingLimit) {
    String cypher = "MATCH (u:User {user_id: $seedId})-" + relPattern +
                    "-(similar:User) " +
                    "WHERE NOT similar.user_id IN $seedSet " +
                    "RETURN DISTINCT similar.user_id AS userId LIMIT $limit";

    Map<String, Object> params = new HashMap<>();
    params.put("seedId", seedId);
    params.put("seedSet", new ArrayList<>(seedSet));
    params.put("limit", remainingLimit);

    try (Session session = neo4jDriver.session(SessionConfig.forDatabase("neo4j"))) {
        return session.readTransaction(tx -> {
            org.neo4j.driver.Result result = tx.run(cypher, params);
            List<String> ids = new ArrayList<>();
            while (result.hasNext()) ids.add(result.next().get("userId").asString());
            return ids;
        });
    }
}

/**
 * TODO: 你来填 —— 按 expand_type 返回 Cypher 可变长关系模式片段。
 *   expand_type = "co_visit" → 沿 CO_VISIT 走 1..depth 跳
 *   expand_type = "co_taste" → 沿 CO_TASTE 走 1..depth 跳
 *   expand_type = "both"     → 同时允许 CO_VISIT 和 CO_TASTE（注意 Cypher 多关系类型语法）
 *
 * 期望产出（depth=2 时）:
 *   co_visit → "[:CO_VISIT*1..2]"
 *   co_taste → "[:CO_TASTE*1..2]"
 *   both     → "[:CO_VISIT|CO_TASTE*1..2]"
 */
private String buildRelationshipPattern(String expandType) {
    switch (expandType.toLowerCase()) {
        case "co_visit":
            // TODO: 你来填
            return null;
        case "co_taste":
            // TODO: 你来填
            return null;
        case "both":
            // TODO: 你来填 —— 关系类型用 "|" 分隔，*1..N 放在最后
            return null;
        default:
            log.warn("Unknown expandType '{}', defaulting to CO_VISIT", expandType);
            return "[:CO_VISIT*1.." + depth + "]";
    }
}
```

**对照建图过程**（`GraphBuildJob` 的 9 阶段，图源是 MySQL，**无** `LOAD CSV`、**无** `MATCH (n) DETACH DELETE`、**无** `IN TRANSACTIONS`）:

| 阶段 | 来源 | 产出 |
|------|------|------|
| 1 | — | `CREATE CONSTRAINT/INDEX IF NOT EXISTS`（User/Restaurant/Cuisine/Taste/Scene 唯一约束 + city/cuisine_type 索引） |
| 2 | MySQL `t_user LEFT JOIN t_id_mapping` | `User` 节点 |
| 3 | MySQL `t_restaurant` | `Restaurant` 节点 |
| 4 | `t_restaurant.cuisine_type` | `Cuisine` + `BELONGS_TO` |
| 5 | `t_menu_item.taste_tags` + `scene_tag` | `Taste` + `HAS_TASTE`（子阶段 5b 建 `Scene`，**当前不挂边**） |
| 6 | MySQL `t_order` 自连接 | `CO_VISIT`（同店下单用户对） |
| 7 | Neo4j 内读口味向量 + 内存余弦 | `CO_TASTE`（相似度 > 0.3） |
| 8 | MySQL `t_track_event` / `t_order` | `VIEWED` / `ORDERED` |
| 9 | 镜像所有边到 MySQL `t_user_graph_edge`（对称双写） | 供 MySQL 递归 CTE 后端对比 |

> 关系只有 6 种: `BELONGS_TO` / `HAS_TASTE` / `CO_VISIT` / `CO_TASTE` / `VIEWED` / `ORDERED`。代码里**没有** `PREFERS` / `LIKES`，也**没有** `:Crowd` / `:IN_CROWD` 节点——口味画像由 `(User)-[:ORDERED]->(Restaurant)-[:HAS_TASTE]->(Taste)` 聚合得到。所有层都指向默认 `neo4j` 库。

> 🔎 **CO_VISIT / CO_TASTE 的方向性（容易踩坑）**：在 Neo4j 里，这两条关系是**有向单边**（建图时 `MERGE (u1)-[:CO_VISIT]->(u2)`，只存 `u1→u2` 一个方向）。查询时靠 Cypher 的**无向模式** `-[]-` 把它"等价"成双向遍历（`MATCH (u:User)-[:CO_VISIT*1..2]-(similar:User)`，注意箭头方向被去掉了）。
>
> **对称双写（u1→u2 和 u2→u1 各一行）只发生在 phase 9 的 MySQL 镜像表 `t_user_graph_edge`**——这正是 MySQL 递归 CTE 后端能正常遍历的前提（递归 CTE 不会自动"反向找"，必须事先把反向边也插进去）。Neo4j 不需要双写，靠 Cypher 无向模式即可。这也是为什么 §4 的"为什么阶段 9 要对称双写"是一个针对 MySQL 的设计问题。

### 任务 B — ALS 伪评分生成（`ALSRecJob`）

`ALSRecJob`（Scala，YARN 上跑）从 Hive ODS 读埋点与订单，把行为映射为伪评分，再叠加上 HBase 读来的人群增强伪评分，喂给 `ALS.setImplicitPrefs(true)`。**留一处空给你填**: 行为到伪评分的 `CASE` 表达式。

源码: `db-course-spark/src/main/scala/com/db/course/spark/ALSRecJob.scala`

```scala
// ALSRecJob.scala —— Step 1: 读行为伪评分
private def readBehaviorRatings(
    spark: SparkSession, odsDb: String, dt: String, windowDays: Int): DataFrame = {
  import spark.implicits._

  val dtLocal = LocalDate.parse(dt, DateTimeFormatter.ofPattern("yyyyMMdd"))
  val startDt = dtLocal.minusDays(windowDays)
    .format(DateTimeFormatter.ofPattern("yyyyMMdd"))

  val trackRatings = spark.sql(
    s"""
       |SELECT COALESCE(user_id, device_id) AS user_key, restaurant_id,
       |  CASE event_type
       |    WHEN 'order'     THEN 5.0
       |    WHEN 'click'     THEN 3.0
       |    WHEN 'search'    THEN 2.0
       |    WHEN 'page_view' THEN LEAST(1.0 + COALESCE(duration_ms, 0) / 60000.0 * 0.5, 2.0)
       |    ELSE 0.0
       |  END AS rating,
       |  'behavior' AS source
       |FROM $odsDb.ods_track_event
       |WHERE restaurant_id IS NOT NULL
       |  AND dt >= '$startDt' AND dt <= '$dt'
       |  AND event_type IN ('order', 'click', 'search', 'page_view')
       |""".stripMargin)

  // 完成订单补一条强正样本
  val orderRatings = spark.sql(
    s"""
       |SELECT COALESCE(user_id, device_id) AS user_key, restaurant_id,
       |  5.0 AS rating, 'behavior' AS source
       |FROM $odsDb.t_order
       |WHERE status = 'completed' AND create_time >= '$startDt'
       |""".stripMargin)

  trackRatings.unionAll(orderRatings)
    .groupBy("user_key", "restaurant_id")
    .agg(max("rating").as("rating"))
    .withColumn("source", lit("behavior"))
}
```

> **TODO: 你来填**（伪评分映射）—— 如果把上面的 `CASE` 改成更"显式反馈友好"的口径，比如:
> - `order` → 1.0（强隐式正样本）
> - `click` / `search` → 0.3–0.5 区间
> - `page_view` → 按停留时长 0.3–0.5
>
> 自己写一版映射（提示: ALS 隐式反馈对**相对值**敏感，整体放缩不影响排序，但区分度会影响推荐多样性）。提交前在 `ALSRecJob.scala` 改完即可，CI 会重新打 jar。

后续步骤框架已搭好，**不需要改动**:
- Step 2 `generateCrowdRatings` — 从 HBase `crowd_packet` 读人群成员，按菜系/口味过滤餐厅做 crossJoin，每用户最多 `--max-pseudo-per-user=200` 条人群增强伪评分（默认 2.0）。
- Step 4 `trainALS` — `setRank(10).setMaxIter(10).setRegParam(0.1).setAlpha(40.0).setImplicitPrefs(true)`。
- Step 5 `generateRecs` — `recommendForAllUsers(topN=50)`，`IndexToString` 还原原 ID。
- Step 6/7/7b — 分别写 Hive `ads.ads_als_rec`、HBase `als_rec`（CF=`rec`，部署命名空间 `default`）、回填 MySQL `ads_als_rec`（best-effort，失败不致命）。

---

## 3. 运行与验证

**全部在 DolphinScheduler 上运行 workflow**（jar 已由 CI 打包上传）。登录 DS → 项目 `db-course-<id>` → 依次手动触发:

| Workflow | 作用 | 关键参数（DS 任务参数面板） |
|----------|------|----------------------------|
| `graph-build` | 从 MySQL 构建/刷新 Neo4j 图谱（9 阶段） | `--dt 20260605`、`--neo4j-uri bolt://...`、`--mysql-url jdbc:mysql://...` |
| `crowd-expand` | 调用 `CrowdExpandProcedure` 图遍历扩展 | `<crowdId> <depth> <expandType> <limit> <outputCrowdId>` |
| `als-rec` | ALS 训练 + Top-N 推荐三处落库 | `--dt 20260605 --als-rank 10 --top-n 50 --max-pseudo-per-user 200` |

验证（在 DS 任务日志里看 + 用 REST API 复核）:

```bash
# 1) graph-build 阶段 9 日志应出现（CO_VISIT 对称双写）
#    "Phase 9 completed: CO_VISIT=N, CO_TASTE=M, VIEWED=.., ORDERED=.."

# 2) crowd-expand 日志末尾应给出扩展比
#    "Expansion ratio: 1.89", "Output crowd ID: crowd_expand_co_visit_..."

# 3) ALS 推荐 —— 端点 GET /api/rec/{userId}?limit=
curl "http://<crowd-api>/api/rec/u_B4E3A1D02C05?limit=10"

# 4) 图扩展 —— 用 DS 的 crowd-expand workflow 计时/扩展比（见下方【C2】）
#    （HTTP 端点 POST /api/crowd/graph/expand 当前返回空，见下方【C2】说明）
```

> 端点 `GET /api/rec/{userId}?limit=` 由 crowd-api 暴露，后端切换靠 Spring profile（`hbase` vs `mysql`）。图扩展的端点 `POST /api/crowd/graph/expand` 见下方【C2】已知限制。

### 【C2】已知限制：`POST /api/crowd/graph/expand` 当前返回空

crowd-api 的 Neo4j 后端 `GraphQueryServiceNeo4jImpl.expandCrowd()` 写的 Cypher 是：

```cypher
MATCH (seed:User)-[:IN_CROWD]->(:Crowd {crowd_id: $seedCrowdId}) ...
```

但 **`GraphBuildJob` 根本没有建 `:Crowd` 节点和 `:IN_CROWD` 关系**（前述 9 个阶段只产 `BELONGS_TO/HAS_TASTE/CO_VISIT/CO_TASTE/VIEWED/ORDERED`）。所以这条 HTTP 端点在当前镜像里**必然返回空集**——这是已知限制，不是你填错了 Cypher。

> **怎么实测图扩展延迟 / 扩展比**：请改用 DolphinScheduler 的 `crowd-expand` workflow。它跑的是独立 Java main `CrowdExpandProcedure`，逻辑是**从 HBase 读种子用户 → 对每个种子跑正确的 Cypher（`MATCH (u:User {user_id:$seedId})-[:CO_VISIT*1..2]-(similar:User) ...`）→ 把扩展结果写回 HBase 新 crowd_id**。workflow 日志末尾会打印 `Expansion ratio: X.XX` 和 `Output crowd ID: ...`，这就是图扩展的"实测"数据，请用它的耗时和扩展比填到 §4 的对比表里。

---

## 4. 观察与思考

### 对比表一: 图扩展（Neo4j 图遍历 vs MySQL 递归 CTE）

MySQL 后端 `GraphQueryServiceMysqlImpl`（`@Profile("mysql-graph")`）用 `WITH RECURSIVE` 在 `t_user_graph_edge` 邻接表上做递归遍历，等价于 Neo4j 的 N 度扩展，源码 `db-course-crowd/.../service/mysql/GraphQueryServiceMysqlImpl.java`。`MAX_DEPTH=4` 硬上限——再深 MySQL 就崩了。

| 扩展深度 | Neo4j 图遍历（`both` 模式） | MySQL 递归 CTE | 备注 |
|---------|---------------------------|----------------|------|
| 1 | < 10ms | 数十 ms | 都还行，单跳 JOIN |
| 2 | 数十 ms | 数百 ms | MySQL 递归开始变慢 |
| 3 | 百毫秒级 | 秒级 | MySQL 指数增长 |
| 4 | 仍可控 | 接近/触发 `MAX_DEPTH` 上限 | MySQL 实测不建议 |

> 上表为量级参考，真实延迟以你实测为准。Neo4j 的优势在于**索引邻接**（每个节点直接挂邻居指针，遍历 O(1)），MySQL 递归 CTE 每一跳都要 JOIN 一次邻接表，深度越大中间结果集指数膨胀。

### 对比表二: ALS 推荐（HBase vs MySQL）

| 维度 | HBase（CF=`rec`） | MySQL（`ads_als_rec`） |
|------|------------------|----------------------|
| 查询 | 单 rowkey 点查 → JSON 数组解出 Top-N | `WHERE user_id=? AND dt=? ORDER BY rank LIMIT ?` 走 `(user_id, dt)` 索引 |
| 单用户延迟 | ~ms 级 | 数 ms ~ 数十 ms |
| 写入路径 | `ALSRecJob` Step 7 `foreachPartition` 批量 Put | Step 7b JDBC 批量 INSERT（best-effort） |
| 一致性 | 同一份 `recsDF` 落两端 | 同上 |

### 思考题

1. **为什么 MySQL 递归 CTE 在深跳时劣于 Neo4j？** 从邻接存储 vs 关系表 JOIN、索引结构、中间结果集规模三个角度分析。这条结论如何呼应 [实验 5](05-backend-compare.md) 的"不同 workload 选不同存储"主线？
2. `GraphBuildJob` 阶段 9 为什么把 CO_VISIT/CO_TASTE **对称双写**（`u1→u2` 和 `u2→u1` 各一行）到 `t_user_graph_edge`？如果只写单向，递归 CTE 会出什么问题？
3. ALS 用隐式反馈（`setImplicitPrefs(true)`）而不是显式 1–5 星评分。本项目里"伪评分"为什么不能直接当显式评分用？人群增强伪评分（`source='crowd_aug'`，rating=2.0）和真实行为伪评分在矩阵分解时权重是否相同？
4. `CrowdExpandProcedure` 为什么是独立 Java main 而不是 Neo4j `@Procedure` 插件？两种方案在部署、事务边界、与 HBase 交互上各有什么取舍？

---

## 下一步

图与推荐都跑通后，进入 [实验 2 · 数据生成与埋点采集（回顾）](02-data-and-tracking.md)，回到数据源头看埋点是怎么写进 `events.log` 的。
