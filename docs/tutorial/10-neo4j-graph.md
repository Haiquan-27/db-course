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
  (VIEWED / ORDERED / PREFERS          │
   / LIKES)                            │
```

### 1.2 关系类型

| 关系 | 起点 | 终点 | 属性 | 含义 |
|------|------|------|------|------|
| `VIEWED` | User | Restaurant | count, last_time | 用户浏览过餐厅 |
| `ORDERED` | User | Restaurant | count, total_spend, last_time | 用户在餐厅下过单 |
| `PREFERS` | User | Cuisine | weight | 用户偏好菜系 |
| `LIKES` | User | Taste | weight | 用户喜欢口味 |
| `CO_VISIT` | User | User | common_restaurant, count | 同店消费用户 |
| `CO_TASTE` | User | User | taste, similarity | 相似口味用户 |
| `BELONGS_TO` | Restaurant | Cuisine | — | 餐厅属于某菜系 |
| `HAS_TASTE` | Restaurant | Taste | — | 餐厅有某口味 |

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

### 2.1 构建流程 (8 个阶段)

```
阶段1: 清除旧数据
  MATCH (n) DETACH DELETE n

阶段2: 创建 User 节点
  从 t_user 读取 → CREATE (:User {user_id, device_id, city})

阶段3: 创建 Restaurant 节点
  从 t_restaurant 读取 → CREATE (:Restaurant {restaurant_id, name, ...})

阶段4: 创建 Cuisine/Taste/Scene 节点
  从菜品标签中提取 → CREATE (:Cuisine {name}), (:Taste {name}), (:Scene {name})

阶段5: 创建 VIEWED / ORDERED 关系
  ods_track_event → MATCH (u:User), (r:Restaurant) → MERGE (u)-[:VIEWED]->(r)

阶段6: 创建 BELONGS_TO / HAS_TASTE 关系
  餐厅菜系/口味 → MATCH (r:Restaurant), (c:Cuisine) → MERGE (r)-[:BELONGS_TO]->(c)

阶段7: 创建 CO_VISIT 关系
  t_order GROUP BY restaurant_id
  → 同一餐厅下单的用户两两之间创建 CO_VISIT

阶段8: 创建 CO_TASTE 关系
  用户的 taste_tags 计算余弦相似度
  → 相似度 > 0.6 的用户之间创建 CO_TASTE
```

### 2.2 Java 实现

```java
// GraphBuildJob.java
public class GraphBuildJob {
    public static void main(String[] args) {
        String dt = parseArg(args, "--dt");
        String uri = parseArg(args, "--neo4j-uri", "bolt://localhost:7687");

        try (Driver driver = GraphDatabase.driver(uri, AuthTokens.basic("neo4j", "password"))) {
            try (Session session = driver.session()) {
                // 阶段1: 清空
                session.run("MATCH (n) DETACH DELETE n");

                // 阶段2: 创建用户节点
                session.run("""
                    CALL {
                        LOAD CSV FROM 'hdfs:///warehouse/dwd/user_base/dt=${dt}' AS row
                        CREATE (u:User {user_id: row[0], device_id: row[1], city: row[2]})
                    } IN TRANSACTIONS OF 10000 ROWS
                """.replace("${dt}", dt));

                // 阶段7: CO_VISIT (同店消费)
                session.run("""
                    MATCH (u1:User)-[:ORDERED]->(r:Restaurant)<-[:ORDERED]-(u2:User)
                    WHERE u1 <> u2
                    MERGE (u1)-[c:CO_VISIT {common_restaurant: r.restaurant_id}]->(u2)
                    ON CREATE SET c.count = 1
                    ON MATCH SET c.count = c.count + 1
                """);

                // 阶段8: CO_TASTE (相似口味)
                session.run("""
                    MATCH (u1:User)-[:LIKES]->(t:Taste)<-[:LIKES]-(u2:User)
                    WHERE u1 <> u2
                    WITH u1, u2, COLLECT(t.name) AS common_tastes, COUNT(t) AS similarity
                    WHERE similarity >= 3
                    MERGE (u1)-[c:CO_TASTE {similarity: similarity}]->(u2)
                """);
            }
        }
    }
}
```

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

### 3.3 存储过程实现

```java
// CrowdExpandProcedure.java
@Procedure(name = "crowd.expand", mode = Mode.WRITE)
@Description("crowd.expand(seedUserIds, depth, type) - 从种子用户 N 度扩展")
public Stream<ExpandResult> expand(
    @Name("seedUserIds") List<String> seedUserIds,
    @Name("depth") Long depth,
    @Name("type") String type
) {
    String relationshipType = type.equals("co_visit") ? "CO_VISIT" : "CO_TASTE";

    String query = String.format("""
        MATCH (seed:User)-[:%s*1..%d]-(expanded:User)
        WHERE seed.user_id IN $seedUserIds
        RETURN COLLECT(DISTINCT expanded.user_id) AS expandedUsers
    """, relationshipType, depth);

    Result result = tx.execute(query,
        Map.of("seedUserIds", seedUserIds));

    List<Node> expandedUsers = (List<Node>) result.next().get("expandedUsers");
    return expandedUsers.stream()
        .map(n -> new ExpandResult(n.getProperty("user_id").toString()));
}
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

```cypher
-- 和喜欢辣的用户吃同一家店的人还喜欢什么菜系?
MATCH (u1:User)-[:LIKES]->(t:Taste {name: '辣'})
MATCH (u1)-[:CO_VISIT]-(u2:User)
MATCH (u2)-[:PREFERS]->(c:Cuisine)
WHERE u1 <> u2
RETURN c.name AS cuisine, COUNT(DISTINCT u2) AS interested_users
ORDER BY interested_users DESC;

-- 推荐: 某用户可能喜欢的餐厅
// 找到和该用户同店消费的人 → 这些人还去过哪些餐厅
MATCH (u:User {user_id: 'u_B4E3A1D02C05'})-[:CO_VISIT]-(similar:User)
MATCH (similar)-[:ORDERED]->(r:Restaurant)
WHERE NOT EXISTS {
  MATCH (u)-[:ORDERED|VIEWED]->(r)
}
RETURN r.name AS restaurant, COUNT(DISTINCT similar) AS recommend_score,
       r.cuisine_type, r.avg_rating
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

| 扩展深度 | Neo4j 耗时 | MySQL 耗时 | 说明 |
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

# 登录: neo4j / password
```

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
| 事务太大 OOM | 插入数据未分批 | 使用 `IN TRANSACTIONS OF 10000 ROWS` |
| CO_VISIT 关系过多 | 热门餐厅导致笛卡尔积 | 过滤掉下单人数 > 1000 的热门餐厅 |
| MySQL 递归 CTE 超时 | 深度 > 3 | 控制深度, 使用 `LIMIT` |

---

## 下一步

完成图扩展后，进入 [教程 2: 数据库对比实验](02-database-compare.md) 学习 @Profile 切换和 Benchmark。
