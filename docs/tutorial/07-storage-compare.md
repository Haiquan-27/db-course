# 教程 7: 存储性能对比实验 — @Profile 切换

> 目标: 通过三个对比实验，直观感受不同存储中间件在各自擅长的场景下的性能差异。切换存储后端只需修改一个 Profile 参数。

---

## 1. @Profile 切换机制

### 1.1 原理

Spring 的 `@Profile` 注解可以根据激活的 profile 注入不同的 Bean 实现:

```java
// 接口定义
public interface CrowdQueryService {
    CrowdPacketVO getCrowdById(String crowdId, int page, int size);
    List<String> exportCrowdUsers(String crowdId);
}

// HBase 实现 (主)
@Service
@Profile("hbase")
public class CrowdQueryServiceHBaseImpl implements CrowdQueryService {
    @Override
    public CrowdPacketVO getCrowdById(String crowdId, int page, int size) {
        // HBase scan: RowKey 前缀扫描
        // 例: STARTROW => crowd_dinner_spicy_20260605_a3f2|000000
        //     ENDROW   => crowd_dinner_spicy_20260605_a3f2|zzzzzz
    }
}

// MySQL 实现 (对比)
@Service
@Profile("mysql")
public class CrowdQueryServiceMysqlImpl implements CrowdQueryService {
    @Override
    public CrowdPacketVO getCrowdById(String crowdId, int page, int size) {
        // MySQL: SELECT * FROM t_crowd_user
        //        WHERE crowd_id = ? LIMIT ?, ?
        // 千万级数据下性能明显落后于 HBase
    }
}
```

### 1.2 切换方式

```bash
# 方式1: 命令行参数
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=hbase    # 使用 HBase
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=mysql    # 使用 MySQL

# 方式2: 修改 application.yml
spring:
  profiles:
    active: hbase   # 改为 mysql / neo4j / mongo / mysql-json / mysql-graph
```

### 1.3 六种 Profile 一览

| Profile | 所属接口 | 后端存储 | 对比对象 | 教学要点 |
|---------|---------|---------|---------|---------|
| `hbase` | CrowdQueryService | HBase | mysql | 宽表 vs 行式, RowKey 扫描 vs 分页 |
| `mysql` | CrowdQueryService | MySQL | hbase | 关系型做海量点查的性能瓶颈 |
| `neo4j` | GraphQueryService | Neo4j | mysql-graph | 原生图遍历 vs 递归CTE |
| `mysql-graph` | GraphQueryService | MySQL 递归CTE | neo4j | 关系型模拟图遍历的局限性 |
| `mongo` | AdCreativeReadService | MongoDB | mysql-json | 文档模型 vs JSON列 |
| `mysql-json` | AdCreativeReadService | MySQL JSON | mongo | JSON_EXTRACT 的开销 |

---

## 2. 实验1: HBase vs MySQL 人群包查询

### 2.1 实验目的

对比 HBase (宽表 + RowKey 扫描) 和 MySQL (关系表 + 分页) 在海量人群包查询中的性能差异。

### 2.2 预期结果

```
HBase: 12ms (RowKey 范围扫描, 直接定位到数据块)
MySQL: 2340ms (OFFSET 分页 + JOIN 千万级表)
加速比: ~195x
```

### 2.3 执行步骤

```bash
# 步骤1: 启动 HBase 后端
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=hbase

# 步骤2: 执行 Benchmark (HBase)
curl "http://localhost:8081/api/benchmark/crowd-query?crowd_id=crowd_dinner_spicy_20260605_a3f2&page=1&size=1000"

# 响应:
{
  "benchmarks": [
    {"backend": "hbase", "latency_ms": 12, "status": "success"}
  ]
}

# 步骤3: 停止 → 切换到 MySQL 后端
# 停止 SpringBoot, 重新启动:
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=mysql

# 步骤4: 执行 Benchmark (MySQL)
curl "http://localhost:8081/api/benchmark/crowd-query?crowd_id=crowd_dinner_spicy_20260605_a3f2&page=1&size=1000"

# 响应:
{
  "benchmarks": [
    {"backend": "mysql", "latency_ms": 2340, "status": "success"}
  ]
}

# 步骤5: 双端对比 (Benchmark API 自动执行两端)
curl "http://localhost:8081/api/benchmark/crowd-query/compare?crowd_id=crowd_dinner_spicy_20260605_a3f2"
```

### 2.4 结果解读

```json
{
  "summary": {
    "hbase_vs_mysql_speedup": "195x",
    "analysis": "HBase 优势来自: 1) RowKey 前缀扫描 O(log N) vs MySQL OFFSET O(N) 2) 无 JOIN 开销 3) 列族存储减少 I/O"
  },
  "recommendation": "人群包查询场景应使用 HBase, MySQL 不适合千万级点查"
}
```

### 2.5 为什么差这么多

```
HBase 查询过程:
  1. RowKey = crowd_dinner_spicy_...|u_B4E3...
  2. 通过 RowKey 定位到 RegionServer
  3. RegionServer 在 MemStore / HFile 中查找
  4. 返回结果
  总时间: ~12ms (范围扫描, 无 JOIN)

MySQL 查询过程:
  1. SELECT * FROM t_crowd_user
     WHERE crowd_id = 'crowd_dinner_spicy_...'
     ORDER BY user_id LIMIT 1000 OFFSET 500000
  2. OFFSET 500000 → 需要扫描 500000 行再跳过
  3. 即使有索引, OFFSET 大时也要回表查询
  总时间: ~2340ms (OFFSET 导致全表扫描)
```

---

## 3. 实验2: Neo4j vs MySQL 图扩展

### 3.1 实验目的

对比 Neo4j (原生图遍历) 和 MySQL (递归 CTE) 在 N 度关系扩展中的性能差异。

### 3.2 预期结果

```
1度扩展: Neo4j ~2ms   MySQL ~50ms   (差异不大)
2度扩展: Neo4j ~5ms   MySQL ~800ms  (差异明显)
3度扩展: Neo4j ~15ms  MySQL ~15s+   (指数级差异)
4度扩展: Neo4j ~50ms  MySQL 崩溃/超时
```

### 3.3 执行步骤

```bash
# 步骤1: 启动 Neo4j 后端
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=neo4j

# 步骤2: 执行 2度扩展 Benchmark
curl -X POST "http://localhost:8081/api/benchmark/graph-expand" \
  -H "Content-Type: application/json" \
  -d '{
    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
    "expand_depth": 2,
    "expand_type": "co_visit"
  }'

# 预期响应 (Neo4j):
{
  "benchmarks": [
    {"backend": "neo4j", "operation": "expand_2deg", "latency_ms": 5}
  ]
}

# 步骤3: 切换到 MySQL 图后端
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=mysql-graph

# 步骤4: 执行同样的 Benchmark (MySQL 递归CTE)
curl -X POST "http://localhost:8081/api/benchmark/graph-expand" \
  -H "Content-Type: application/json" \
  -d '{
    "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
    "expand_depth": 2,
    "expand_type": "co_visit"
  }'

# 预期响应 (MySQL):
{
  "benchmarks": [
    {"backend": "mysql", "operation": "expand_2deg", "latency_ms": 800}
  ]
}
```

### 3.4 结果解读

```
Neo4j 2度扩展: 5ms
MySQL 2度扩展: 800ms
加速比: 160x

为什么 Neo4j 快这么多?
  - Neo4j 使用"索引邻接" (index-free adjacency)
  - 每个节点直接存储邻居节点的指针
  - 图遍历 = 沿着指针走, 每次跳转 O(1)
  - 不需要 JOIN, 不需要全表扫描

MySQL 为什么慢?
  - 每次递归深度都要 JOIN t_order 表
  - 2度扩展需要扫描: 种子用户订单 × 同店用户订单
  - 热门餐厅可能有 1000+ 用户 → 笛卡尔积 100万+ 行
```

---

## 4. 实验3: MongoDB vs MySQL JSON 广告创意读取

### 4.1 实验目的

对比 MongoDB (文档模型) 和 MySQL (JSON 列) 在读取嵌套广告创意文档时的性能差异。

### 4.2 预期结果

```
MongoDB: ~5ms (嵌套文档一次读出)
MySQL JSON: ~30ms (JSON_EXTRACT 解析开销)
加速比: ~6x
```

### 4.3 执行步骤

```bash
# 步骤1: 启动 MongoDB 后端
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=mongo

# 步骤2: 查询广告创意
curl "http://localhost:8081/api/benchmark/ad-creative?ad_id=ad_hdl_hotpot_promo_001"

# 预期响应 (MongoDB):
{
  "benchmarks": [
    {"backend": "mongo", "latency_ms": 5, "status": "success"}
  ]
}

# 步骤3: 切换到 MySQL JSON 后端
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.profiles=mysql-json

# 步骤4: 执行同样的查询
curl "http://localhost:8081/api/benchmark/ad-creative?ad_id=ad_hdl_hotpot_promo_001"

# 预期响应 (MySQL JSON):
{
  "benchmarks": [
    {"backend": "mysql-json", "latency_ms": 32, "status": "success"}
  ]
}
```

### 4.4 结果解读

```
MongoDB 比 MySQL JSON 快 6x, 主要原因:
  1. BSON 原生: MongoDB 的 BSON 格式可以直接反序列化为文档对象
  2. MySQL JSON 需要解析 JSON 文本字符串
  3. MongoDB 嵌套文档一次磁盘 I/O 读取
  4. MySQL JSON 列存储在行中, 嵌套深时解析开销更大
```

---

## 5. Benchmark API 参考

### 5.1 API 列表

```bash
# 人群包查询对比
GET /api/benchmark/crowd-query?crowd_id=xxx&page=1&size=1000

# 图扩展对比
POST /api/benchmark/graph-expand
Body: {"seed_crowd_id": "xxx", "expand_depth": 2, "expand_type": "co_visit"}

# 广告创意对比
GET /api/benchmark/ad-creative?ad_id=xxx

# 双端对比 (同时测两个后端)
GET /api/benchmark/crowd-query/compare?crowd_id=xxx
```

### 5.2 Benchmark 响应格式

```json
{
  "benchmarks": [
    {
      "backend": "hbase",
      "operation": "get_crowd_by_id",
      "page": 1,
      "size": 1000,
      "latency_ms": 12,
      "status": "success"
    },
    {
      "backend": "mysql",
      "operation": "get_crowd_by_id",
      "page": 1,
      "size": 1000,
      "latency_ms": 2340,
      "status": "success"
    }
  ],
  "summary": {
    "hbase_vs_mysql_speedup": "195x",
    "winner": "hbase"
  }
}
```

---

## 6. 实验矩阵总结

| 实验 | 对比 | 主存储 | 对比存储 | 预期加速比 | 核心原因 |
|------|------|--------|---------|-----------|---------|
| 1 | 人群包查询 | HBase (12ms) | MySQL (2340ms) | 195x | RowKey扫描 vs OFFSE分页 |
| 2 | 图扩展 | Neo4j (5ms) | MySQL (800ms) | 160x | 索引邻接 vs 递归JOIN |
| 3 | 广告创意 | MongoDB (5ms) | MySQL (32ms) | 6x | BSON原生 vs JSON解析 |

---

## 7. Dashboard 性能对比面板

前端实时看板中的"存储性能对比"面板会自动显示这些数据:

```
┌──────────────────────────────────────────────┐
│  存储性能对比 (实时刷新)                        │
│                                              │
│  人群包查询:                                  │
│  HBase:   12ms ▎                             │
│  MySQL: 2340ms █████████████████████████████  │
│                                              │
│  图扩展 (2度):                                │
│  Neo4j:    5ms ▎                             │
│  MySQL:  800ms ████████████                  │
│                                              │
│  广告创意读取:                                 │
│  MongoDB:  5ms ▎                             │
│  MySQL:   32ms ▍                              │
└──────────────────────────────────────────────┘
```

---

## 8. 教学讨论要点

### 为什么不是"一刀切"的存储方案?

```
问题: 既然 HBase 这么快, 为什么还要用 MySQL?
问题: 既然 Neo4j 这么快, 为什么还要用 MySQL?

答案: 每种数据库有不同的适用场景

HBase 优势: 海量数据的点查和范围查
HBase 劣势: 不支持事务, 不支持复杂 JOIN

MySQL 优势: 事务 (ACID), 复杂查询, 二级索引
MySQL 劣势: 千万级以上分页慢, 图遍历慢

Neo4j 优势: 关系遍历, 路径查询, 社区发现
Neo4j 劣势: 全表扫描慢, 不支持分布式

MongoDB 优势: 灵活 schema, 嵌套文档, 快速开发
MongoDB 劣势: 不支持事务, JOIN 能力弱

结论: "没有银弹" — 每种存储都有最佳场景
```

---

## 下一步

完成性能对比实验后，进入 [教程 8: 数据生成器](08-data-generator.md) 了解如何使用 Playwright 生成海量真实感数据。
