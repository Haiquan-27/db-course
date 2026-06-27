# 教程 2: 数据库对比实验

> 目标：**先动手对比，再理解原因**——通过切换数据库后端，直观感受 HBase / MySQL / Neo4j / MongoDB 在人群包场景下的性能与表达力差异，然后深入理解每种数据库的数据模型和适用场景。

!!! tip "前置条件"
    完成教程 1 的环境验证，确认 4 个 crowd-api 后端实例健康。

---

## 1. 动手：切换后端，观察差异

打开 crowd-frontend，用同一个 crowd_id 分别查询 HBase 和 MySQL 后端：

```bash
# HBase 后端
curl -s -H "X-DB-Backend: hbase" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/crowd_dinner_spicy_20260625_a3f2?page=1&size=100" \
  | python3 -m json.tool | head -5

# MySQL 后端
curl -s -H "X-DB-Backend: mysql" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/crowd_dinner_spicy_20260625_a3f2?page=1&size=100" \
  | python3 -m json.tool | head -5

# 计时对比
for b in hbase mysql neo4j mongo; do
  echo -n "$b: "
  curl -s -o /dev/null -w "%{time_total}s\n" -H "X-DB-Backend: $b" \
    "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/suggestions?page=1&size=3"
done
```

你会观察到：**同一个业务请求，不同后端返回速度差异巨大**——这正是本课程的核心实验。

---

## 2. @Profile 切换机制

为什么切换一个下拉框就能换数据库？Spring 的 `@Profile` 注解根据激活的 profile 注入不同的 Bean 实现：

```java
// 接口定义
public interface CrowdQueryService {
    CrowdPacketVO getCrowdById(String crowdId, int page, int size);
    List<String> exportCrowdUsers(String crowdId);
}

// HBase 实现
@Service
@Profile("hbase")
public class CrowdQueryServiceHBaseImpl implements CrowdQueryService { ... }

// MySQL 实现
@Service
@Profile("mysql")
public class CrowdQueryServiceMysqlImpl implements CrowdQueryService { ... }

// Neo4j 实现
@Service
@Profile("neo4j")
public class GraphQueryServiceNeo4jImpl implements GraphQueryService { ... }

// MongoDB 实现
@Service
@Profile("mongo")
public class AdCreativeReadServiceMongoImpl implements AdCreativeReadService { ... }
```

集群部署了 **4 个 crowd-api 实例**（`crowd-api-hbase` / `crowd-api-mysql` / `crowd-api-mysql-graph` / `crowd-api-mysql-json`），每个激活一个或两个 Profile。其中 `neo4j`、`mongo` 是 `crowd-api-hbase` 实例的二级 Profile（同实例内同时激活 `hbase,neo4j,mongo`），不单独部署。前端 `X-DB-Backend` header → nginx 路由到对应实例。

六种 Profile 一览：

| Profile | 所属接口 | 后端存储 | 对比对象 | 教学要点 |
|---------|---------|---------|---------|---------|
| `hbase` | CrowdQueryService | HBase | mysql | 宽表 vs 行式, RowKey 扫描 vs 分页 |
| `mysql` | CrowdQueryService | MySQL | hbase | 关系型做海量点查的性能瓶颈 |
| `neo4j` | GraphQueryService | Neo4j | mysql-graph | 原生图遍历 vs 递归CTE |
| `mysql-graph` | GraphQueryService | MySQL 递归CTE | neo4j | 关系型模拟图遍历的局限性 |
| `mongo` | AdCreativeReadService | MongoDB | mysql-json | 文档模型 vs JSON列 |
| `mysql-json` | AdCreativeReadService | MySQL JSON | mongo | JSON_EXTRACT 的开销 |

---

## 3. 实验 1: HBase vs MySQL 人群包查询

### 3.1 执行

```bash
# HBase 后端
curl "http://localhost:8081/api/benchmark/crowd-query?crowd_id=crowd_dinner_spicy_20260605_a3f2&page=1&size=1000"

# MySQL 后端
curl "http://localhost:8081/api/benchmark/crowd-query?crowd_id=crowd_dinner_spicy_20260605_a3f2&page=1&size=1000"

# 双端对比
curl "http://localhost:8081/api/benchmark/crowd-query/compare?crowd_id=crowd_dinner_spicy_20260605_a3f2"
```

### 3.2 预期结果

```
HBase: 12ms (RowKey 范围扫描, 直接定位到数据块)
MySQL: 2340ms (OFFSET 分页 + JOIN 千万级表)
加速比: ~195x
```

### 3.3 为什么差这么多

**HBase 查询过程**：

```
RowKey = reversed(crowd_id) + \x00 + reversed(user_id)
→ 通过 RowKey 定位 RegionServer
→ MemStore / HFile 查找
→ 返回结果
总时间: ~12ms (范围扫描, 无 JOIN)
```

HBase 的 RowKey 设计是关键：`reversed(crowd_id) + \x00 + reversed(user_id)`（crowd_id 与 user_id 都做字节反转）。同一个 crowd_id 的所有 user_id 在 HFile 中物理连续存储，一次范围扫描即可取出，无需索引查找，无需 JOIN。

**MySQL 查询过程**：

```sql
SELECT * FROM t_crowd_user
WHERE crowd_id = 'crowd_dinner_spicy_...'
ORDER BY user_id LIMIT 1000 OFFSET 500000
```

即使 `crowd_id` 有索引，`OFFSET 500000` 导致 MySQL 必须扫描 500000 行再跳过。千万级表 + 大 OFFSET = 慢。

### 3.4 HBase 深入：列族宽表

HBase 中人群包表的存储模型：

```
表名: crowd:<id>_packet（每租户命名约定；基础总表为 `crowd:crowd_packet`，CF `cf`）
RowKey: reversed(crowd_id) + \x00 + reversed(user_id)
列族: cf
列: cf:device_id | cf:tags | cf:add_time | cf:expire_time (TTL 90 天)
```

- **宽表**：一行可以有数百万列（但本系统用"一行一个 user"模型）
- **RowKey 前缀扫描**：`Scan` 设置 `STARTROW` 和 `STOPROW`，O(log N) 定位 + 顺序读取
- **两阶段分页**：先 Scan 取 crowd_id 下的 user_id 列表（页 1），再 Batch Get 取详情（页 2+）

适用场景：海量点查、范围扫描、时间序列。不适用：复杂 JOIN、事务、多条件筛选。

---

## 4. 实验 2: Neo4j vs MySQL 图扩展

### 4.1 执行

```bash
# Neo4j 后端
curl -X POST "http://localhost:8081/api/crowd/graph/expand" \
  -H "Content-Type: application/json" \
  -d '{"seed_crowd_id":"crowd_dinner_spicy_20260605_a3f2","expand_depth":2,"expand_type":"co_visit"}'

# MySQL 图后端
curl -X POST "http://localhost:8081/api/crowd/graph/expand" \
  -H "Content-Type: application/json" \
  -d '{"seed_crowd_id":"crowd_dinner_spicy_20260605_a3f2","expand_depth":2,"expand_type":"co_visit"}'
```

!!! note "Benchmark 端点仅覆盖人群包查询"
    `/api/benchmark` 只有 `GET /crowd-query` 一个端点（基准 `CrowdQueryService`）。图扩展（`POST /api/crowd/graph/expand`）与广告创意（`GET /api/ad/creative/{adId}`）没有专门的 benchmark 端点，对比请直接调各自服务端点并自行计时。

### 4.2 预期结果

```
1度扩展: Neo4j ~2ms   MySQL ~50ms   (差异不大)
2度扩展: Neo4j ~5ms   MySQL ~800ms  (差异明显)
3度扩展: Neo4j ~15ms  MySQL ~15s+   (指数级差异)
4度扩展: Neo4j ~50ms  MySQL 崩溃/超时
```

### 4.3 为什么差这么多

**Neo4j 索引邻接**：每个节点直接存储邻居节点的指针，图遍历 = 沿指针走，每次跳转 O(1)，无需 JOIN，无需全表扫描。Cypher 的变长路径 `MATCH (u)-[:CO_VISIT*1..2]->(v)` 一条语句表达 N 度扩展。

**MySQL 递归 CTE**：每增加一度，递归需要自 JOIN `t_user_graph_edge` 表。2 度扩展 = 种子用户订单 × 同店用户订单，热门餐厅 1000+ 用户 → 笛卡尔积 100 万+ 行。

### 4.4 Neo4j 深入：属性图模型

```
节点类型: User, Restaurant, Cuisine, Taste, Scene
关系类型: VIEWED, ORDERED, BELONGS_TO, HAS_TASTE, CO_VISIT, CO_TASTE

Cypher 查询示例:
  MATCH (u:User {user_id: 'u_12345'})-[:CO_VISIT*1..2]->(v:User)
  RETURN DISTINCT v.user_id
  // 变长路径 *1..2 表示 1 度或 2 度
```

适用场景：关系遍历、路径查询、社区发现、推荐系统。不适用：全表 COUNT、水平扩展、复杂事务。

---

## 5. 实验 3: MongoDB vs MySQL JSON 广告创意

### 5.1 执行

```bash
# MongoDB 后端
curl "http://localhost:8081/api/ad/creative/ad_hdl_hotpot_promo_001"

# MySQL JSON 后端
curl "http://localhost:8081/api/ad/creative/ad_hdl_hotpot_promo_001"
```

### 5.2 预期结果

```
MongoDB: ~5ms (嵌套文档一次读出)
MySQL JSON: ~30ms (JSON_EXTRACT 解析开销)
加速比: ~6x
```

### 5.3 为什么差这么多

MongoDB 的 BSON 格式可以直接反序列化为文档对象，嵌套字段一次磁盘 I/O 读取。MySQL 的 `JSON_EXTRACT(creative_data, '$.elements[0].text')` 需要解析 JSON 文本字符串，嵌套越深开销越大。

### 5.4 MongoDB 深入：文档模型

```javascript
// MongoDB 文档结构
{
  "_id": ObjectId("..."),
  "ad_id": "ad_hdl_hotpot_promo_001",
  "template": "carousel",
  "elements": [
    { "type": "image", "url": "https://...", "text": "限时优惠" },
    { "type": "button", "action": "order", "label": "立即下单" }
  ],
  "targeting": { "cuisine": "火锅", "scene": "晚餐" }
}
```

vs MySQL 的等价存储：

```sql
-- MySQL JSON 列
CREATE TABLE t_ad_creative (
  ad_id VARCHAR(64) PRIMARY KEY,
  creative_data JSON,       -- 整个文档塞进一列
  ...
);
-- 查询需要 JSON_EXTRACT
SELECT JSON_EXTRACT(creative_data, '$.elements[0].text') FROM t_ad_creative WHERE ad_id = ?;
```

适用场景：灵活 schema、嵌套文档、快速迭代。不适用：跨文档 JOIN、分布式事务。

---

## 6. 四种数据库速览

| 维度 | HBase | MySQL | Neo4j | MongoDB |
|------|-------|-------|-------|---------|
| **数据模型** | 列族宽表 | 关系表 | 属性图 | 文档 (BSON) |
| **查询范式** | Scan/Get (RowKey) | SQL (SELECT/JOIN) | Cypher (图遍历) | find/aggregate |
| **本系统角色** | 人群包存储主库 | 业务库 + 元数据 + 对比基线 | 图关系扩展 | 广告创意存储 |
| **核心优势** | 海量范围扫描 O(log N) | ACID 事务 + 复杂 JOIN | 索引邻接 O(1) 跳转 | 嵌套文档一次读取 |
| **核心劣势** | 无事务、无 JOIN | 大 OFFSET 慢、递归 CTE 慢 | 全表 COUNT 慢、不分布式 | 跨文档 JOIN 弱 |
| **工业场景** | 时序数据、推荐特征、消息历史 | 交易系统、ERP、CMS | 社交网络、知识图谱、风控 | 内容管理、日志分析、配置 |

---

## 7. MySQL 变体后端：用关系型硬模拟

除了四种主后端，还有两个 MySQL 变体用于对比教学：

| Profile | 接口 | 模拟方式 | 与原生对比 |
|---------|------|---------|-----------|
| `mysql-graph` | GraphQueryService | MySQL 递归 CTE (`WITH RECURSIVE`) | 对比 Neo4j：递归 JOIN 爆炸 vs 索引邻接 |
| `mysql-json` | AdCreativeReadService | MySQL `JSON_EXTRACT` | 对比 MongoDB：JSON 解析开销 vs BSON 原生 |

教学意义：让学生看到"用不合适的工具硬做"的代价——MySQL 能做图遍历和 JSON 存储，但性能和表达力远不如专用数据库。

---

## 8. 选型决策树

```mermaid
flowchart TD
    A[需要什么操作?] --> B{海量范围扫描?}
    B -->|是| C[HBase]
    B -->|否| D{图遍历/关系查询?}
    D -->|是| E{深度 > 2?}
    E -->|是| F[Neo4j]
    E -->|否| G[MySQL 递归 CTE 可行]
    D -->|否| H{灵活 schema / 嵌套文档?}
    H -->|是| I[MongoDB]
    H -->|否| J{需要 ACID 事务?}
    J -->|是| K[MySQL]
    J -->|否| L[按场景选]
```

**反模式表**：

| 场景 | 错误选择 | 正确选择 | 原因 |
|------|---------|---------|------|
| 千万级人群包分页 | MySQL OFFSET | HBase Scan | OFFSET O(N) vs RowKey O(log N) |
| 3 度好友扩展 | MySQL 递归 CTE | Neo4j Cypher | 笛卡尔积爆炸 vs O(1) 跳转 |
| 嵌套广告创意读取 | MySQL JSON | MongoDB 文档 | JSON_EXTRACT 解析 vs BSON 原生 |
| 跨表事务 | HBase / MongoDB | MySQL | HBase/Mongo 不支持多行事务 |

---

## 9. 每种数据库做不好的事

| 数据库 | 不擅长的操作 | 原因 |
|--------|-------------|------|
| **HBase** | 复杂 JOIN、多条件筛选、事务 | 无二级索引（除 RowKey）、无 SQL JOIN、单行原子性 |
| **MySQL** | 大 OFFSET 分页、深层递归 CTE | OFFSET 需扫描跳过、递归 JOIN 笛卡尔积 |
| **Neo4j** | 全表 COUNT、水平扩展、复杂事务 | Community 单节点、遍历快但统计慢 |
| **MongoDB** | 跨文档 JOIN、分布式事务 | 文档模型天然隔离、多文档事务性能差 |

---

## 10. 实验矩阵

| 实验 | 对比 | 主存储 | 对比存储 | 预期加速比 | 核心原因 |
|------|------|--------|---------|-----------|---------|
| 人群包查询 | HBase vs MySQL | HBase (12ms) | MySQL (2340ms) | 195x | RowKey扫描 vs OFFSET分页 |
| 图扩展 | Neo4j vs MySQL | Neo4j (5ms) | MySQL (800ms) | 160x | 索引邻接 vs 递归JOIN |
| 广告创意 | MongoDB vs MySQL | MongoDB (5ms) | MySQL (32ms) | 6x | BSON原生 vs JSON解析 |

---

## 11. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| 切换后端无响应 | nginx upstream 缺失 | 确认对应 `crowd-api-<backend>-svc` 已部署且健康 |
| HBase 查询返回空 | RowKey 前缀对不上 | 确认 `--student-id` 和 `--hbase-table` 参数正确 |
| Neo4j 返回空 | 图未构建 | 先跑 `neo4j-graph-build` workflow |
| Mongo 后端连不上 | 默认连公用 Mongo | mongo 后端由 `crowd-api-hbase` / `crowd-api-mysql` 实例（装载 mongo 二级 profile）提供，改其 `MONGODB_URI` 指向 FQDN（见 [连接串](../deployment/connection-strings.md)） |
| MySQL-graph 报"表不存在" | `t_user_graph_edge` 未灌数 | 由 `neo4j-graph-build` 同时回写，或手动从 CO_VISIT 关系导出 |
| Benchmark 返回 timeout | 数据量不足 | 先跑 data-generator 生成足够数据 |

---

## 下一步

完成数据库对比实验后，进入 [教程 3: 大数据全流程实操](03-bigdata-pipeline-walkthrough.md) 端到端走通数据生成→Spark→HBase→服务展示的完整链路。
