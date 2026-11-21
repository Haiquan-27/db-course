# 实验 8 · 图扩展与推荐（进阶）

这是把前面 ODS/ADS 串起来的进阶实验。前置：[实验 4 · Spark ODS](04-spark-ods.md)（ALS 的行为数据来源）、[实验 7 · ADS 人群包](07-spark-ads.md)（HBase 种子人群）。注意：这两个进阶 job 都**不读 DWS 标签宽表**——`GraphBuildJob` 读 MySQL 维表/订单/埋点，`ALSRecJob` 读 Hive ODS 行为数据。

构建两个阶段的 job：

- 任务一（图）：`GraphBuildJob`（从 MySQL 维表 + DWS 标签建 Neo4j 图）+ `CrowdExpandProcedure`（N 度扩展）。
- 任务二（推荐）：`ALSRecJob`（行为伪评分 → ALS → 推荐落库）。

全程不部署、不打包：jar 由 CI 自动构建并上传 DolphinScheduler。在 fork 里按 I/O spec 写代码，仓库里的真实 job 是参考答案。完整数据流见 [`architecture/data-flow.md`](../architecture/data-flow.md)。

---

## 层职责

```mermaid
graph LR
  subgraph 输入
    A1[MySQL 维表<br/>t_user/t_restaurant/t_menu_item]
    A2[MySQL t_order/t_track_event<br/>+ Hive &lt;id&gt;_ods 行为数据]
    A3[HBase default:&lt;id&gt;_packet 种子]
  end
  subgraph 构建层
    B1[GraphBuildJob<br/>9 阶段建 Neo4j 图]
    B2[CrowdExpandProcedure<br/>N 度扩展]
    B3[ALSRecJob<br/>ALS 隐式推荐]
  end
  subgraph 输出
    C1[Neo4j 图]
    C2[HBase default:&lt;id&gt;_packet 扩展后人群]
    C3[Hive &lt;id&gt;_ads.ads_als_rec]
    C4[HBase default:&lt;id&gt;_als_rec CF=rec]
    C5[MySQL ads_als_rec 回填]
  end
  A1 --> B1 --> C1
  A2 --> B1
  C1 --> B2
  A3 --> B2 --> C2
  A2 --> B3 --> C3
  A3 --> B3
  B3 --> C4
  B3 --> C5
```

| 任务 | 作业 | 语言/运行方式 | DS workflow | 调度 |
|------|------|--------------|------------|------|
| 图构建 | `GraphBuildJob`（9 阶段） | Java，本地 `java -jar`（不经 YARN） | `neo4j-graph-build` | 每日 03:00 |
| 图扩展 | `CrowdExpandProcedure`（独立 main，非 `@Procedure` 插件） | Java | `crowd-expand` | 每日 04:00 |
| 推荐 | `ALSRecJob` | Scala，提交到 YARN（`10.100.1.114:8032`） | `als-rec` | 每日 04:00 |

---

## 输入 Spec

### 任务一（图）输入

**MySQL 维表**（`GraphBuildJob` 的图源，不用 `LOAD CSV`）：

| 表 | 关键列 | 用途 |
|----|--------|------|
| `t_user` | `user_id, city, district` | 阶段 2 建 `User` 节点（左连 `t_id_mapping` 补 `device_id`） |
| `t_restaurant` | `restaurant_id, name, cuisine_type, price_level, city, district, tags` | 阶段 3 建 `Restaurant`；阶段 4 派生 `Cuisine` + `BELONGS_TO` |
| `t_menu_item` | `restaurant_id, taste_tags, scene_tag` | 阶段 5 建 `Taste` + `HAS_TASTE`；子阶段 5b 建 `Scene`（当前不挂边） |
| `t_order` | `user_id, restaurant_id, status, actual_amount, create_time` | 阶段 6 自连接产 `CO_VISIT`；阶段 8 产 `ORDERED` |
| `t_track_event` | `user_id, restaurant_id, event_type, event_time` | 阶段 8 产 `VIEWED`（`event_type='page_view'`） |

示例（`t_restaurant` 一行）：

```text
restaurant_id=r_001  cuisine_type=火锅  price_level=3  city=上海  tags=family,late-night
```

**HBase 种子人群**（`CrowdExpandProcedure` 的输入，标准部署表 `default:<id>_packet`，CF=`cf`）：

- RowKey 格式：`reverse(crowd_id) + 0x00 + user_id`（分隔符是 **NUL 字节 0x00**，不是空格；早期文档写的 `' '` 是错的）。前缀扫描时反转 `crowd_id` 做范围。
- `CrowdExpandProcedure` 按 `reverseCrowdId(crowdId)` 算前缀，开 `Scan` 读出种子 `user_id` 列表。
- 注意 writer（`CrowdComputeJob`）的 RowKey 是 `reverse(crowd_id) + 0x00 + reverse(user_id)`，而 `CrowdExpandProcedure` 读出的是原始字节、不会把 user_id 反转回来。当前代码里扩展 job 拿到的种子 user_id 实际是反转字符串；实验时要在日志里核对。

### 任务二（推荐）输入

**Hive ODS 行为事件**（`ALSRecJob.readBehaviorRatings`，回看窗口 `--rec-window`，默认 30 天）：

```sql
-- <id>_ods.ods_track_event 的事件类型 → 伪评分（CASE 映射）
SELECT COALESCE(user_id, device_id) AS user_key, restaurant_id,
  CASE event_type
    WHEN 'order'     THEN 5.0
    WHEN 'click'     THEN 3.0
    WHEN 'search'    THEN 2.0
    WHEN 'page_view' THEN LEAST(1.0 + COALESCE(duration_ms,0)/60000.0*0.5, 2.0)
    ELSE 0.0
  END AS rating
FROM <id>_ods.ods_track_event
WHERE restaurant_id IS NOT NULL AND dt BETWEEN startDt AND dt
  AND event_type IN ('order','click','search','page_view');
-- <id>_ods.t_order 完成订单补一条 rating=5.0 的强正样本
```

**HBase 人群成员**（`ALSRecJob.generateCrowdRatings` 读 `default:<id>_packet`，解析 RowKey 反推出 `(user_id, crowd_category)`），与 `t_restaurant`/`t_menu_item` 做 crossJoin 生成 `source='crowd_aug'`、rating=2.0 的伪评分。

---

## 输出 Spec

### 任务一输出：Neo4j 图 + HBase 扩展人群

**Neo4j 图**（`GraphBuildJob` 产出，全部指向默认 `neo4j` 库）：

- 节点（5 种）：`User`、`Restaurant`、`Cuisine`、`Taste`、`Scene`。
- 关系（只有 6 种，代码里无 `PREFERS`/`LIKES`）：`BELONGS_TO`、`HAS_TASTE`、`CO_VISIT`、`CO_TASTE`、`VIEWED`、`ORDERED`。
- 唯一约束：`User.user_id`、`Restaurant.restaurant_id`、`Cuisine.name`、`Taste.name`、`Scene.name`。
- 索引：`User.city`、`Restaurant.cuisine_type`、`Restaurant.city`。

**MySQL 镜像表**（阶段 9 产出，供 `mysql-graph` 递归 CTE 后端对比）：

```sql
CREATE TABLE t_user_graph_edge (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  user_a VARCHAR(64) NOT NULL,
  user_b VARCHAR(64) NOT NULL,
  relationship_type VARCHAR(32) NOT NULL,  -- CO_VISIT/CO_TASTE/VIEWED/ORDERED
  weight DOUBLE,
  dt VARCHAR(8),
  INDEX idx_uga_type (user_a, relationship_type),
  INDEX idx_ugb_type (user_b, relationship_type)
);
```

**HBase 扩展后人群**（`CrowdExpandProcedure` 写回 `default:<id>_packet`，CF=`cf`）：新 `crowd_id`（如 `crowd_expand_co_visit_20260605_b7e1`），RowKey = `reverse(outputCrowdId) + 0x00 + userId`，列 `tags=["graph_expanded"]`、`add_time=<now>`。

> **RowKey 读写不一致（当前代码的真实 bug）**：`CrowdExpandProcedure` 写的是 `reverse(outputCrowdId) + 0x00 + 原始 userId`；而 `CrowdComputeJob` 写的是 `reverse(crowdId) + 0x00 + reverse(userId)`。两个 job 对同一张表用了不同的 user_id 编码，导致扩展出来的人群和原始人群的 RowKey 不能互相匹配。`ALSRecJob.generateCrowdRatings` 按 `CrowdComputeJob` 的约定把 user_id 反转回来，所以它扫到 `CrowdExpandProcedure` 写的扩展人群行时也会解错。实验里可以用 `hbase shell` 的 `scan` 观察两种行键的差异。

### 任务二输出：三处落库

| 目标 | 表/CF | 写入方式 |
|------|-------|---------|
| Hive ADS | `<id>_ads.ads_als_rec`（分区 `dt`） | `INSERT OVERWRITE`，列 `user_id, device_id, restaurant_id, predicted_score, rank` |
| HBase | `default:<id>_als_rec`，CF=`rec` | `foreachPartition` 批量 Put，列 `restaurant_ids/scores/data_sources/gen_date/model_version/num_recs`（JSON 数组） |
| MySQL | `db_course_crowd_<id>.ads_als_rec` | JDBC 批量 INSERT（best-effort，失败不致命） |

> **表结构差异**：`init-hive-tables` 内嵌的 `ads_als_rec` 是 **5 列**（`user_id, device_id, restaurant_id, predicted_score, rank`），和 `ALSRecJob` 的 `INSERT` 一致，直接跑没问题。但 `config/hive-ddl.sql` 里的参考 DDL 是 **7 列**且列名不同（`predicted_rating` / `data_source` / `model_version` / `rec_gen_date`，没有 `device_id`）；拿它建 Hive 表会与 job 列数/列名不匹配。以 init DDL 为准，或同步改 job 与 DDL。MySQL 侧 `ads_als_rec` 走的是另一套 7 列 schema（`predicted_rating` 等），由 job 自己 `CREATE TABLE IF NOT EXISTS`。

---

## 构建要点

仓库里 `GraphBuildJob.java` / `CrowdExpandProcedure.java` / `ALSRecJob.scala` 是参考答案。在你的 fork 里按下面的 I/O spec 从零写，提交后 CI 会重新打 jar 上传 DS。

### 任务一：图构建 + 扩展

#### `GraphBuildJob` 9 阶段（建图）

核心约束（全部源码核对过）：

1. 不用 `LOAD CSV`、不用 `MATCH (n) DETACH DELETE n`、不用 `IN TRANSACTIONS`。9 个阶段全部从 MySQL 读数 → `UNWIND $rows` → `MERGE` 批量写（`BATCH_SIZE=1000`）。
2. 关系只有 6 种（无 `PREFERS`/`LIKES`）。口味画像不是直接挂边，而是 `(User)-[:ORDERED]->(Restaurant)-[:HAS_TASTE]->(Taste)` 这条三元路径聚合出来的。
3. CO_VISIT / CO_TASTE 在 Neo4j 是有向单边：阶段 6/7 只 `MERGE (u1)-[:CO_VISIT]->(u2)`，存一个方向。遍历时靠 Cypher 的无向模式 `-[]-` 等价双向（`MATCH (u:User)-[:CO_VISIT*1..N]-(similar:User)`，去掉箭头）。
4. 阶段 9 只对 MySQL `t_user_graph_edge` 对称双写（`u1→u2` 和 `u2→u1` 各一行）——这是 MySQL 递归 CTE 能遍历的前提（递归 CTE 不会自动反向找，必须事先把反向边插进去）。

| 阶段 | 来源 | 产出 |
|------|------|------|
| 1 | — | `CREATE CONSTRAINT/INDEX IF NOT EXISTS`（5 唯一约束 + 3 索引） |
| 2 | `t_user LEFT JOIN t_id_mapping` | `User` 节点 |
| 3 | `t_restaurant` | `Restaurant` 节点 |
| 4 | `t_restaurant.cuisine_type` | `Cuisine` + `BELONGS_TO` |
| 5 | `t_menu_item.taste_tags` | `Taste` + `HAS_TASTE`（5b 建 `Scene`，当前不挂边） |
| 6 | `t_order` 自连接 | `CO_VISIT`（同店下单用户对，`o1.user_id < o2.user_id` 避免重复） |
| 7 | Neo4j 内读口味向量 + 内存余弦 | `CO_TASTE`（相似度 > 0.3） |
| 8 | `t_track_event` / `t_order` | `VIEWED`（page_view）/ `ORDERED`（completed） |
| 9 | 镜像所有边到 `t_user_graph_edge`（CO_VISIT/CO_TASTE 对称双写） | 供 MySQL 递归 CTE 后端 |

思考：阶段 9 为什么对 `t_user_graph_edge` 对称双写？只写单向会让递归 CTE 出什么问题？

#### `CrowdExpandProcedure`（N 度扩展）

关键点：它是独立 Java main（命令行参数 + HBase + driver），不是 Neo4j `@Procedure` 插件。流程：

1. 读种子：HBase 按 `reverse(crowd_id)` 前缀扫描 → 种子 `user_id` 列表。
2. 逐种子 Cypher：`driver.readTransaction`，按 `expand_type` 拼关系模式（详见下表）。
3. 去重 + limit 截断 → 写回 HBase 新 `crowd_id`，`tags=["graph_expanded"]`。

关系模式（核心逻辑）：

| `expand_type` | 关系模式（depth=N） | 语义 |
|---------------|--------------------|------|
| `co_visit` | `[:CO_VISIT*1..N]` | 沿 CO_VISIT 走 1..N 跳 |
| `co_taste` | `[:CO_TASTE*1..N]` | 沿 CO_TASTE 走 1..N 跳 |
| `both` | `[:CO_VISIT\|CO_TASTE*1..N]` | 同时允许两种关系（`\|` 分隔，`*1..N` 放最后） |

Cypher 模板（注意 `-[]-` 无向，把单边存的关系变成双向遍历）：

```
MATCH (u:User {user_id: $seedId})-<关系模式>-(similar:User)
WHERE NOT similar.user_id IN $seedSet
RETURN DISTINCT similar.user_id AS userId LIMIT $limit
```

#### 已知限制：HTTP `POST /api/crowd/graph/expand` 返回空

crowd-api 的 `GraphQueryServiceNeo4jImpl` 用 `(:User)-[:IN_CROWD]->(:Crowd)` 定位种子，但 `GraphBuildJob` 没建 `:IN_CROWD` / `:Crowd` 这两类节点/关系 → 该端点必然返回空集。图扩展计时请用 DS 的 `crowd-expand` workflow（跑的就是上面这个 `CrowdExpandProcedure`）。所有层都用默认 `neo4j` 库。

参考实现路径：`db-course-neo4j/src/main/java/com/db/course/neo4j/job/GraphBuildJob.java`、`CrowdExpandProcedure.java`。

### 任务二：ALS 推荐（`ALSRecJob`）

核心约束：

1. **伪评分 CASE**（隐式反馈口径，相对值有意义）：`order≈5.0`（含 `t_order` completed 补 5.0）、`click≈3.0`、`search≈2.0`、`page_view≈1.0-2.0`（按 `duration_ms` 放大）。可改成 `order≈1.0、click≈0.3-0.5` 等口径——ALS 隐式反馈对相对值敏感，整体放缩不影响排序。
2. **ALS 参数**（`trainALS`）：`rank=10, maxIter=10, regParam=0.1, alpha=40.0, implicitPrefs=true, coldStartStrategy="drop"`。`StringIndexer` 把 `user_key`/`restaurant_id` 转索引，`IndexToString` 还原原 ID。
3. **每用户最多 200 伪评分**：`--max-pseudo-per-user=200`，用 `Window.partitionBy("user_key").orderBy($"rating".desc)` + `row_number() <= 200` 截断。
4. **写 `default:<id>_als_rec`**：HBase CF=`rec`，列 `restaurant_ids`/`scores`/`data_sources`/`gen_date`/`model_version`/`num_recs`（`to_json(collect_list(...))` 预计算），`foreachPartition` 批量 Put，RowKey = `0x02 + reverse(userId)`。
5. **MySQL 回填**：`backfillAlsRecToMysql` 是 best-effort（失败不致命），目的是让 `@StorageBackend("mysql")` 的 `RecQueryServiceMysqlImpl` 有数据可查——否则 HBase-vs-MySQL 对比没意义。请求时用 `X-Crowd-Backend: mysql` 切到 MySQL 后端。

参考实现路径：`db-course-spark/src/main/scala/com/db/course/spark/ALSRecJob.scala`。

---

## 运行验证

全部在 DolphinScheduler 上跑（项目 `db-course-<id>`，jar 已由 CI 打包上传）。`neo4j-graph-build` 每天 03:00、`als-rec` / `crowd-expand` 每天 04:00；实验里手动触发即可。

| Workflow | 关键参数 |
|----------|---------|
| `neo4j-graph-build` | `--dt 20260605 --neo4j-uri bolt://... --neo4j-user ... --neo4j-password ... --mysql-url jdbc:mysql://...` |
| `crowd-expand` | `<crowdId> <depth> <expandType> <limit> <outputCrowdId>` |
| `als-rec` | `--dt 20260605 --als-rank 10 --top-n 50 --max-pseudo-per-user 200` |

DS 任务日志的关注点：

1. neo4j-graph-build 末尾应出现阶段 9 对称双写统计：`Phase 9 completed: CO_VISIT=N, CO_TASTE=M, VIEWED=.., ORDERED=.. edges written`
2. Neo4j 节点/关系统计应非 0，在 DS 的 Neo4j 任务或 neo4j 容器里执行 `MATCH (n) RETURN count(n);` 和 `MATCH ()-[r]->() RETURN type(r), count(r);`
3. crowd-expand 日志末尾应给扩展比 + 输出 crowd_id：`Expansion ratio: 1.89`、`Output crowd ID: crowd_expand_co_visit_...`
4. als-rec 完成后，浏览器打开 crowd-api 的推荐端点验证（hbase / mysql 两后端，用 `X-Crowd-Backend` 请求头切）：`GET /api/rec/{userId}?limit=10`

端点 `GET /api/rec/{userId}?limit=` 由 crowd-api 暴露，`RecQueryServiceHBaseImpl`（`@StorageBackend("hbase")`，单 RowKey 点查 JSON 数组）与 `RecQueryServiceMysqlImpl`（`@StorageBackend("mysql")`，`WHERE user_id=? AND dt=? ORDER BY rank LIMIT ?` 走索引）两后端返回同一份 Top-N。默认后端由 Redis 的 `storage:default:{id}:crowd` 决定，可用 `-H "X-Crowd-Backend: mysql"` 覆盖。

图扩展的 `POST /api/crowd/graph/expand` 因上面那个已知限制返回空，N 度扩展计时请用 DS `crowd-expand` workflow，看它日志里的耗时和 `Expansion ratio`。

验证通过的标志：

- `MATCH (n) RETURN count(n)` 返回非 0；`MATCH ()-[r:CO_VISIT]->() RETURN count(r)` 大于 0。
- `crowd-expand` 日志 `Expansion ratio` 在 `limit` 截断前为 1.5–3 倍（depth=2，受 `limit` 上限影响）。
- `GET /api/rec/{userId}` 两后端返回相同 Top-N（同一份 `recsDF` 落两端）。

---

## 几个观察点

### 对比一：Neo4j N 度扩展 vs MySQL 递归 CTE

MySQL 后端 `GraphQueryServiceMysqlImpl`（`@StorageBackend("mysql-graph")`，用 `X-Graph-Backend: mysql-graph` 切换）用 `WITH RECURSIVE` 在 `t_user_graph_edge` 上递归遍历，`MAX_DEPTH=4` 硬上限——再深 MySQL 就崩了。

| 扩展深度 | Neo4j（`crowd-expand`，`both` 模式） | MySQL 递归 CTE | 备注 |
|---------|--------------------------------------|----------------|------|
| 1 | < 10ms | 数十 ms | 单跳 JOIN，都还行 |
| 2 | 数十 ms | 数百 ms | MySQL 递归开始变慢 |
| 3 | 百毫秒级 | 秒级 | MySQL 指数增长 |
| 4 | 仍可控 | 接近/触发 `MAX_DEPTH` 上限 | MySQL 实测不建议 |

上表为量级参考，真实延迟以实测为准。Neo4j 的优势在索引邻接（每个节点直接挂邻居指针，遍历 O(1)）；MySQL 递归 CTE 每一跳都要 JOIN 一次邻接表，深度越大中间结果集指数膨胀。

### 对比二：ALS 推荐 HBase vs MySQL

| 维度 | HBase（CF=`rec`） | MySQL（`ads_als_rec`） |
|------|------------------|----------------------|
| 查询 | 单 RowKey 点查 → JSON 数组解出 Top-N | `WHERE user_id=? AND dt=? ORDER BY rank LIMIT ?` 走 `(user_id, dt)` 索引 |
| 单用户延迟 | ~ms 级 | 数 ms ~ 数十 ms |
| 写入路径 | `ALSRecJob` `foreachPartition` 批量 Put | JDBC 批量 INSERT（best-effort） |
| 一致性 | 同一份 `recsDF` 落两端 | 同上 |

思考题：

1. 为什么 MySQL 递归 CTE 深跳时劣于 Neo4j？从邻接存储 vs 关系表 JOIN、索引结构、中间结果集规模三个角度分析。这条结论如何呼应 [实验 7](07-spark-ads.md) 的"不同 workload 选不同存储"主线？
2. `CrowdExpandProcedure` 为什么是独立 Java main 而不是 Neo4j `@Procedure` 插件？两种方案在部署、事务边界、与 HBase 交互上各有什么取舍？
3. ALS 用隐式反馈（`implicitPrefs=true`）而不是显式 1–5 星评分。本项目里"伪评分"为什么不能直接当显式评分用？
4. 串联前面实验：`GraphBuildJob` 的图源是 MySQL 维表（[实验 1](01-overview.md) 的领域模型），`ALSRecJob` 的行为来源是 ODS track + `t_order`（[实验 2](02-data-source.md) 的埋点）+ DWS/ADS 标签（[实验 7](07-spark-ads.md)）。两个进阶 job 分别站在哪一层之上？

---

下一步：图与推荐都跑通后，回顾整条流水线：[实验 2 · 数据生成与埋点采集](02-data-source.md)（数据源头）、[架构 · 数据流全景](../architecture/data-flow.md)（端到端串联）。
