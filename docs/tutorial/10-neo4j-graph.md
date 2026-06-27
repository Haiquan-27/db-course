# 教程 10: Neo4j 图扩展 — 图关系人群扩展

> 目标: 理解 Neo4j 图模型设计、图构建流程、N度人群扩展算法，以及图数据库相比关系型数据库在关系查询上的优势。

---

## 1. 图模型设计

### 1.1 节点类型

```
┌─────────────────┐         ┌──────────────────────┐
│  User            │         │  Restaurant           │
│  user_id         │         │  restaurant_id        │
│  device_id       │         │  name                 │
│  city            │         │  cuisine_type         │
│  cuisine_prefs   │         │  price_level          │
└────────┬────────┘         └──────────┬───────────┘
         │                             │
         │  ┌───────────────┐          │
         │  │  Cuisine       │          │
         │  │  name          │←─────────┤  (BELONGS_TO)
         │  └───────┬───────┘          │
         │          │                  │
         │  ┌───────┴───────┐          │
         │  │  Taste         │←────────┤  (HAS_TASTE)
         │  │  name          │          │
         │  └───────┬───────┘          │
         │          │                  │
         │  ┌───────┴───────┐          │
         │  │  Scene         │          │
         │  │  name          │          │
         └──┴───────────────┘          │
                                       │
  (VIEWED / ORDERED                    │
   CO_VISIT / CO_TASTE)                │
```

> 注：图中只画 User↔Restaurant 的关系。User↔User 的 `CO_VISIT`/`CO_TASTE` 见 §1.2。**不存在** `PREFERS`/`LIKES` 关系——代码中 grep 零命中，菜系/口味画像由 `(User)-[:ORDERED]->(Restaurant)-[:BELONGS_TO|HAS_TASTE]->(...)` 聚合得到（见 §2.1 阶段 7）。

### 1.2 关系类型

| 关系 | 起点 | 终点 | 属性 | 含义 |
|------|------|------|------|------|
| `VIEWED` | User | Restaurant | count, last_time | 用户浏览过餐厅 |
| `ORDERED` | User | Restaurant | count, total_spend, last_time | 用户在餐厅下过单 |
| `CO_VISIT` | User | User | common_restaurant, count | 同店消费用户 |
| `CO_TASTE` | User | User | taste, similarity | 相似口味用户 |
| `BELONGS_TO` | Restaurant | Cuisine | — | 餐厅属于某菜系 |
| `HAS_TASTE` | Restaurant | Taste | — | 餐厅有某口味 |

> 实际由 `GraphBuildJob` 创建的关系只有：`BELONGS_TO` / `HAS_TASTE` / `CO_VISIT` / `CO_TASTE` / `VIEWED` / `ORDERED`。`CO_TASTE` 不是从某个 `LIKES` 关系派生，而是先沿 `(User)-[:ORDERED]->(Restaurant)-[:HAS_TASTE]->(Taste)` 聚合出每个用户的口味向量，再算余弦相似度（> 0.3）建边（见 §2.1 阶段 7）。`Scene` 节点存在但当前不挂边。

### 1.3 CO_VISIT vs CO_TASTE 对比

```
CO_VISIT (同店消费):
  用户A 和 用户B 在同一家餐厅下过单
  → 物理接近性: "和你吃同一家店的人"

  用途: 基于物理行为的协同过滤
  例: 用户A在海底捞下单 → CO_VISIT用户B也在海底捞下单
      → 推荐B也喜欢的其他餐厅给A

CO_TASTE (相似口味):
  用户A 和 用户B 的口味标签相似度 > 阈值
  → 语义接近性: "和你口味相同的人"

  用途: 基于偏好的协同过滤
  例: 用户A口味标签"辣:0.9,火锅:0.8"
      → CO_TASTE用户B口味标签"辣:0.8,川菜:0.7"
      → 推荐B也喜欢的川菜馆给A
```

---

## 2. GraphBuildJob — 图构建

### 2.1 构建流程 (9 个阶段)

`GraphBuildJob` 的**数据源是 MySQL**（不是 HDFS/CSV），用 JDBC 分批读取，再用 `UNWIND $rows ... MERGE` 批量写 Neo4j。整个作业**不**会执行 `MATCH (n) DETACH DELETE n` 清空（依赖约束 + `MERGE` 幂等），也**没有** `LOAD CSV FROM hdfs:///...` 或 `IN TRANSACTIONS OF 10000 ROWS`。

```
阶段1: 建约束/索引 (CREATE CONSTRAINT/INDEX IF NOT EXISTS)
  User/Restaurant/Cuisine/Taste/Scene 唯一约束 + city/cuisine_type 索引

阶段2: User 节点 — MySQL t_user LEFT JOIN t_id_mapping
  SELECT u.user_id, u.city, u.district, m.device_id ...
  → UNWIND $rows MERGE (u:User {user_id}) SET u.city, u.district, u.device_id

阶段3: Restaurant 节点 — MySQL t_restaurant
  → MERGE (r:Restaurant {restaurant_id}) SET name/cuisine_type/price_level/...

阶段4: Cuisine 节点 + BELONGS_TO — 来自 t_restaurant.cuisine_type
  → MERGE (c:Cuisine {name}); MATCH (r),(c) MERGE (r)-[:BELONGS_TO]->(c)

阶段5: Taste 节点 + HAS_TASTE — 来自 t_menu_item.taste_tags
  拆 comma 分隔 → MERGE (t:Taste); MATCH (r),(t) MERGE (r)-[:HAS_TASTE]->(t)
  (子阶段 5b: 同样从 t_menu_item.scene_tag 建 Scene 节点，当前不挂边)

阶段6: CO_VISIT — MySQL t_order 自连接
  SELECT o1.user_id, o2.user_id, o1.restaurant_id, COUNT(*)
  FROM t_order o1 JOIN t_order o2
    ON o1.restaurant_id=o2.restaurant_id AND o1.user_id<o2.user_id
  WHERE status='completed' GROUP BY ...
  → MATCH (u1),(u2) MERGE (u1)-[:CO_VISIT {common_restaurant}]->(u2) SET count

阶段7: CO_TASTE — 在 Neo4j 内读口味向量算余弦相似度
  先 MATCH (u:User)-[:ORDERED]->(:Restaurant)-[:HAS_TASTE]->(t:Taste)
       RETURN u.user_id, t.name, count(*) AS score
  → 内存里两两算 cosine，similarity > 0.3 的对
  → MATCH (u1),(u2) MERGE (u1)-[:CO_TASTE]->(u2) SET similarity

阶段8: VIEWED / ORDERED 边 — 来自 MySQL t_track_event / t_order
  VIEWED : SELECT user_id, restaurant_id, COUNT(*), MAX(event_time)
            FROM t_track_event WHERE event_type='page_view' GROUP BY ...
  ORDERED: SELECT user_id, restaurant_id, COUNT(*), SUM(actual_amount), MAX(create_time)
            FROM t_order WHERE status='completed' GROUP BY ...
  → MATCH (u),(r) MERGE (u)-[:VIEWED|ORDERED]->(r) SET count/total_spend/last_time

阶段9: 镜像所有边到 MySQL t_user_graph_edge
  把 CO_VISIT/CO_TASTE/VIEWED/ORDERED 对称写入邻接表，
  供 mysql-graph 后端的递归 CTE 做 Neo4j↔MySQL 对比 (best-effort，失败不致命)
```

### 2.2 Java 实现要点

完整代码见 `db-course-neo4j/src/main/java/com/db/course/neo4j/job/GraphBuildJob.java`。要点：

```java
// GraphBuildJob.java — 九阶段编排
public void run() throws Exception {
    this.neo4jDriver = Neo4jConnectionManager.createDriver(neo4jUri, neo4jUser, neo4jPassword);
    try {
        phase1CreateConstraintsAndIndexes();   // CREATE CONSTRAINT IF NOT EXISTS ...
        phase2ImportUsers();                   // MySQL t_user JOIN t_id_mapping
        phase3ImportRestaurants();             // MySQL t_restaurant
        phase4CreateCuisines();                // Cuisine + BELONGS_TO
        phase5CreateTastes();                  // Taste + HAS_TASTE (+ Scene)
        phase6BuildCoVisitEdges();             // MySQL t_order 自连接
        phase7BuildCoTasteEdges();             // Neo4j 内读向量 + 内存 cosine
        phase8BuildViewedOrderedEdges();       // MySQL t_track_event / t_order
        phase9MirrorEdgesToMysqlGraph();       // 镜像到 t_user_graph_edge
    } finally {
        Neo4jConnectionManager.closeDriver(neo4jDriver);
    }
}

// 每个阶段都用批次 JDBC 读 + UNWIND 写，例如阶段 2：
private void importUserBatch(List<Map<String,Object>> rows) {
    String cypher = "UNWIND $rows AS row " +
        "MERGE (u:User {user_id: row.userId}) " +
        "SET u.city = row.city, u.district = row.district, u.device_id = row.deviceId";
    Neo4jConnectionManager.executeWrite(neo4jDriver, cypher, Map.of("rows", rows));
}
```

> 默认参数 `--neo4j-password=neo4j`（见 `parseArg(args, "--neo4j-password", "neo4j")`）。但 `config/docker-compose.yml` 把 Neo4j 密码设成了 `password`（`NEO4J_AUTH: neo4j/password`），`application-neo4j.yml` 也是 `password`。**因此独立跑这个 jar 时务必显式传 `--neo4j-password password`**，否则鉴权失败。

---

## 3. CrowdExpandProcedure — 人群扩展

### 3.1 N 度扩展算法

```
输入: seed_crowd_id (种子人群包)
       expand_depth = 2
       expand_type = "co_visit"

                  3度
       用户D ───── CO_VISIT ───── 用户G
         │                            │
         │ 2度                         │ 2度
         │                            │
       用户B ───── CO_VISIT ───── 用户E
         │                            │
         │ 1度             1度         │
         │                            │
  ┌─── 用户A (种子) ──── CO_VISIT ──── 用户C
  │       │                            │
  │       │ 2度             2度         │
  │       │                            │
  │     用户F                        用户H
  │
  └── 种子人群中所有用户

扩展结果 = {种子人群} ∪ {1度邻居} ∪ {2度邻居}
```

### 3.2 Cypher 实现

```cypher
// N度人群扩展 (CrowdExpandProcedure)
// 输入: seedUserIds (种子用户ID列表), depth (扩展深度)
// 输出: 扩展后的用户集合

// 1度扩展:
MATCH (seed:User)-[:CO_VISIT]-(firstDegree:User)
WHERE seed.user_id IN $seedUserIds
RETURN DISTINCT firstDegree.user_id AS expanded_user

// 2度扩展:
MATCH (seed:User)-[:CO_VISIT*1..2]-(expanded:User)
WHERE seed.user_id IN $seedUserIds
RETURN DISTINCT expanded.user_id AS expanded_user

// CO_VISIT + CO_TASTE 混合扩展:
MATCH (seed:User)-[:CO_VISIT|CO_TASTE*1..2]-(expanded:User)
WHERE seed.user_id IN $seedUserIds
RETURN DISTINCT expanded.user_id AS expanded_user
```

### 3.3 独立 main 实现 (非 Neo4j @Procedure 插件)

`CrowdExpandProcedure`（`db-course-neo4j/.../job/CrowdExpandProcedure.java`）**不是** Neo4j `@Procedure(name="crowd.expand", mode=Mode.WRITE)` 插件，而是一个**独立 Java main**：从 HBase 读种子用户 → driver `readTransaction` 批量跑 Cypher → 写回 HBase。它由 DolphinScheduler 作为 SHELL 任务，或经 `GraphController` REST API（`POST /api/crowd/graph/expand`）触发。

```java
// CrowdExpandProcedure.java — 独立 main (非 @Procedure 插件)
public static void main(String[] args) {
    // <crowdId> <depth> <expandType> <limit> <outputCrowdId> [--hbase-table ...] [--neo4j-...]
    String crowdId       = args[0];            // 种子人群包
    int    depth         = Integer.parseInt(args[1]);
    String expandType    = args[2];            // co_visit / co_taste / both
    int    limit         = Integer.parseInt(args[3]);
    String outputCrowdId = args[4];
    // ... 解析 --hbase-table / --hbase-zk-quorum / --neo4j-uri/user/password
}

// 关系模式按 expandType 选择，both = CO_VISIT|CO_TASTE 混合
private String buildRelationshipPattern(String expandType) {
    switch (expandType.toLowerCase()) {
        case "co_visit": return "[:CO_VISIT*1.." + depth + "]";
        case "co_taste": return "[:CO_TASTE*1.." + depth + "]";
        case "both":     return "[:CO_VISIT|CO_TASTE*1.." + depth + "]";
        default:         return "[:CO_VISIT*1.." + depth + "]";
    }
}

// 每个种子用户一条 readTransaction (默认 db=neo4j, 见 §6.1 警告)
private List<String> expandSingleUser(String seedId, Set<String> seedSet,
                                      String relPattern, int remainingLimit) {
    String cypher = "MATCH (u:User {user_id: $seedId})-" + relPattern +
                    "-(similar:User) " +
                    "WHERE NOT similar.user_id IN $seedSet " +
                    "RETURN DISTINCT similar.user_id AS userId LIMIT $limit";
    try (Session session = neo4jDriver.session(SessionConfig.forDatabase("neo4j"))) {
        return session.readTransaction(tx -> {
            Result r = tx.run(cypher, Map.of("seedId", seedId,
                                             "seedSet", new ArrayList<>(seedSet),
                                             "limit", remainingLimit));
            List<String> ids = new ArrayList<>();
            while (r.hasNext()) ids.add(r.next().get("userId").asString());
            return ids;
        });
    }
}
// Step 4: 把扩展结果 Put 回 HBase (rowkey = reverse(outputCrowdId) + " " + userId)
```

---

## 4. Cypher 查询示例

### 4.1 基本查询

```cypher
-- 查看所有节点类型和数量
MATCH (n) RETURN labels(n) AS type, COUNT(*) AS cnt
ORDER BY cnt DESC;

-- 查看某用户的完整关系图
MATCH (u:User {user_id: 'u_B4E3A1D02C05'})-[r]-(connected)
RETURN u, type(r) AS relationship, connected
LIMIT 50;

-- 查看某餐厅的顾客
MATCH (u:User)-[:ORDERED]->(r:Restaurant {restaurant_id: 'r_001'})
RETURN u.user_id, u.city, COUNT(*) AS order_count
ORDER BY order_count DESC
LIMIT 20;
```

### 4.2 协同过滤查询

下列查询只使用 `GraphBuildJob` 真实创建的关系（`CO_VISIT`/`CO_TASTE`/`ORDERED`/`HAS_TASTE`/`BELONGS_TO`）。注意：代码里**没有** `[:LIKES]` 或 `[:PREFERS]`，用它们会返回空。

```cypher
// 和"下单过辣味餐厅"的用户吃同一家店的人, 还常去哪些菜系?
// 口味经由 (User)-[:ORDERED]->(Restaurant)-[:HAS_TASTE]->(Taste) 聚合
MATCH (u1:User)-[:ORDERED]->(:Restaurant)-[:HAS_TASTE]->(t:Taste {name: '辣'})
MATCH (u1)-[:CO_VISIT]-(u2:User)
MATCH (u2)-[:ORDERED]->(r2:Restaurant)-[:BELONGS_TO]->(c:Cuisine)
WHERE u1 <> u2
RETURN c.name AS cuisine, COUNT(DISTINCT u2) AS interested_users
ORDER BY interested_users DESC;

// 推荐: 某用户可能喜欢的餐厅
// 找到和该用户同店消费的人 → 这些人还去过哪些餐厅
MATCH (u:User {user_id: 'u_B4E3A1D02C05'})-[:CO_VISIT]-(similar:User)
MATCH (similar)-[:ORDERED]->(r:Restaurant)
WHERE NOT EXISTS {
  MATCH (u)-[:ORDERED|VIEWED]->(r)
}
RETURN r.name AS restaurant, COUNT(DISTINCT similar) AS recommend_score,
       r.cuisine_type, r.price_level
ORDER BY recommend_score DESC
LIMIT 10;
```

### 4.3 路径分析

```cypher
-- 两个用户之间的最短路径
MATCH path = shortestPath(
  (u1:User {user_id: 'u_A001'})-[:CO_VISIT|CO_TASTE*]-(u2:User {user_id: 'u_B999'})
)
RETURN [n IN nodes(path) | n.user_id] AS path_nodes,
       length(path) AS distance;

-- 某餐厅的社区发现 (哪些用户组常去这家店)
MATCH (u:User)-[:ORDERED]->(r:Restaurant {restaurant_id: 'r_001'})
MATCH (u)-[:CO_VISIT]-(u2:User)
RETURN u.user_id, COLLECT(DISTINCT u2.user_id) AS co_visitors
LIMIT 10;
```

---

## 5. Neo4j vs MySQL 递归 CTE 性能对比

### 5.1 MySQL 递归 CTE 实现

```sql
-- MySQL 使用 WITH RECURSIVE 模拟图遍历
WITH RECURSIVE graph_expand AS (
    -- 种子用户 (1度)
    SELECT DISTINCT c.user_id AS expanded_user_id, 1 AS depth
    FROM t_user a
    JOIN t_order o1 ON a.user_id = o1.user_id
    JOIN t_order o2 ON o1.restaurant_id = o2.restaurant_id
    JOIN t_user c ON o2.user_id = c.user_id
    WHERE a.user_id = 'u_B4E3A1D02C05'
      AND c.user_id != a.user_id

    UNION ALL

    -- 递归: N度 (每次 JOIN 性能急剧下降)
    SELECT DISTINCT c.user_id, g.depth + 1
    FROM graph_expand g
    JOIN t_order o1 ON g.expanded_user_id = o1.user_id
    JOIN t_order o2 ON o1.restaurant_id = o2.restaurant_id
    JOIN t_user c ON o2.user_id = c.user_id
    WHERE c.user_id != g.expanded_user_id
      AND g.depth < 3  -- 最大深度
)
SELECT DISTINCT expanded_user_id FROM graph_expand;
```

### 5.2 性能对比

> 下表为**示意值**（量级参考），用于说明 MySQL 递归 CTE 随深度指数增长的形态。真实延迟取决于数据规模、索引、热度和并发，请以实测为准。

| 扩展深度 | Neo4j 耗时 (示意) | MySQL 耗时 (示意) | 说明 |
|---------|-----------|-----------|------|
| 1度 | ~2ms | ~50ms | 简单 JOIN, MySQL 还行 |
| 2度 | ~5ms | ~800ms | MySQL 递归开始变慢 |
| 3度 | ~15ms | ~15s+ | 指数级增长, MySQL 几乎不可用 |
| 4度 | ~50ms | 超时/崩溃 | MySQL 无法处理 |

```
Neo4j 优势的原因:
  - 索引邻接: 每个节点直接存储邻居指针, 遍历 O(1)
  - 无 JOIN: 图遍历 = 沿着指针走, 不需要 JOIN 表
  - 局部性: 相邻节点物理上靠近存储

MySQL 劣势的原因:
  - 每次递归都要 JOIN t_order 和 t_user
  - 随着深度增加, JOIN 的数据量指数增长
  - 无法利用索引优化图遍历
```

---

## 6. 验证与可视化

### 6.1 Neo4j Browser 可视化

```bash
# 访问 Neo4j Browser
open http://localhost:7474

# 登录 (与 config/docker-compose.yml 的 NEO4J_AUTH 一致): neo4j / password
```

!!! warning "库名错配 (重要)"
    `application-neo4j.yml` 把 serving 层指向 `database: ref-graph`，但 `GraphBuildJob` / `CrowdExpandProcedure` 都用 `SessionConfig.forDatabase("neo4j")` 写/读**默认 `neo4j` 库**。结果是 build 写入的数据 serving 端查不到。要么在集群侧建 `ref-graph` 库并把 build 作业也切到该库，要么把 yml 改回 `database: neo4j`。Neo4j Community Edition 只有一个默认库，部署时尤其要注意。

在 Neo4j Browser 中执行以下查询:

```cypher
// 查看小规模子图 (可视化的最佳实践)
MATCH (u:User {user_id: 'u_B4E3A1D02C05'})
OPTIONAL MATCH (u)-[r1:VIEWED|ORDERED]-(rest:Restaurant)
OPTIONAL MATCH (u)-[r2:CO_VISIT]-(similar:User)
RETURN u, r1, rest, r2, similar
LIMIT 100;
```

### 6.2 通过 API 调用图扩展

```bash
# 调用图扩展 API
curl -X POST "http://localhost:8081/api/crowd/graph/expand" \
  -H "Content-Type: application/json" \
  -d '{
    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
    "expand_depth": 2,
    "expand_type": "co_visit",
    "limit": 500000
  }'

# 响应:
{
  "code": 0,
  "data": {
    "expanded_crowd_id": "crowd_expand_co_visit_20260605_b7e1",
    "seed_user_count": 3800000,
    "expanded_user_count": 7200000,
    "expansion_ratio": 1.89,
    "backend": "neo4j"
  }
}
```

### 6.3 切换到 MySQL 对比

```bash
# 使用 MySQL 作为图查询后端 (对比实验)
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=mysql-graph

# 再次调用图扩展 API, 观察延迟差异
# 预期: Neo4j 5ms vs MySQL 800ms+ (2度扩展)
```

---

## 7. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| Neo4j 连接失败 | Bolt 协议端口未开 | 检查 `bolt://localhost:7687` |
| Cypher 查询慢 | 缺少索引 | 创建 `CREATE INDEX FOR (u:User) ON (u.user_id)` |
| 事务太大 OOM | 插入数据未分批 | `GraphBuildJob` 用 JDBC 取数 + `UNWIND $rows ... MERGE`，`BATCH_SIZE=1000` 分批写；如自写大批量写入再考虑 `IN TRANSACTIONS OF N ROWS` |
| CO_VISIT 关系过多 | 热门餐厅导致笛卡尔积 | 过滤掉下单人数 > 1000 的热门餐厅 |
| MySQL 递归 CTE 超时 | 深度 > 3 | 控制深度, 使用 `LIMIT` |

---

## 下一步

完成图扩展后，进入 [教程 2: 数据库对比实验](02-database-compare.md) 学习 @Profile 切换和 Benchmark。
