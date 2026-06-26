# 教程 9: 数据库特性对比实验

> 目标：通过前端"数据库后端选择器"对**同一业务操作**切换不同存储后端，深入理解 HBase / MySQL / Neo4j / Mongo 四种数据库的**数据模型、查询能力、性能特征、适用场景**。本教程是 [教程 7](07-storage-compare.md) 的姊妹篇——教程 7 聚焦 `@Profile` 与 Benchmark API 的"怎么测"，本教程聚焦**前端选择器 + 四种数据库底层差异**的"为什么是这样"。

!!! tip "前置条件"
    - 已完成 [教程 1: 环境搭建](01-setup.md) 中 §8 的数据库后端切换实验。
    - 集群侧：公用层 4 个 `crowd-api-{hbase,mysql,neo4j,mongo}-svc` 实例已部署且 `/actuator/health` 全 200。
    - 本地侧：可按教程 1 §5 各起一个 `crowd-api` 实例（8081~8084）。

---

## 1. 四种数据库速览

| 数据库 | 数据模型 | 查询范式 | 强项 | 弱项 | 典型工业场景 | 在本系统的角色 |
|--------|---------|---------|------|------|-------------|---------------|
| **HBase** | 列族宽表（RowKey + CF + Cell） | Scan / Get（无 SQL） | 海量点查与范围扫描、按 RowKey 毫秒级定位 | 无多行事务、无 JOIN、无二级索引（本教程范畴） | 用户画像宽表、订单明细、IoT 时序 | **人群包存储主库**：`crowd:<sso>_packet` |
| **MySQL** | 关系表（行式 + B+ 树索引） | 标准 SQL（JOIN/事务/CTE） | ACID 事务、复杂关系查询、丰富生态 | 千万级 OFFSET 分页慢、递归 CTE 在深层数据上指数膨胀 | OLTP 业务库、维度表、配置表 | **业务/关系表**：`t_crowd_user` / `t_ad_creative`（JSON 列） |
| **Neo4j** | 属性图（节点 + 关系） | Cypher（声明式图查询） | 多跳关系遍历 O(1) per hop、路径查询 | 不擅长全表扫描、社区版非分布式 | 推荐、社交网络、风控反欺诈 | **用户-餐厅图**：CO_VISIT / CO_TASTE 边，N 度人群扩展 |
| **MongoDB** | 文档（BSON 嵌套结构） | 文档查询 + 聚合管道 | 嵌套文档一次读取、灵活 schema、字段级更新 | 跨文档 JOIN 弱、不支持跨文档事务（4.x 前） | 内容管理、广告创意、Catalog | **广告创意文档**：`ad_creatives` 集合 |

> **核心洞察**：每种数据库都是为某类数据访问模式优化的。本系统故意把**同一份业务**塞进四种存储，让你直观看到"用错存储"的代价。

---

## 2. HBase — 人群包存储主库

### 2.1 数据模型

HBase 是列族（Column Family）宽表存储：每行有一个 **RowKey**（排序的主键），下面挂若干列族，每个列族下是动态的 `qualifier:value` 单元格。**RowKey 是唯一的索引**——所有查询都要尽量围绕 RowKey 设计。

本系统的人群包表 `crowd:<sso>_packet`（学生 sso=`t01` 即 `crowd:t01_packet`）：

```
RowKey   = \x01 + reversed(crowd_id) + \x00 + user_id
列族 cf:  cf:device_id | cf:tags | cf:add_time | cf:expire_time
```

RowKey 设计的两个关键点（见 `config/hbase-create.txt`）：

1. **前缀 `\x01` 作 salt**：分散写入热点到不同 Region（预分区 6 个 region，分割点 `\x02 \x04 \x06 \x08 \x0a`）。
2. **`crowd_id` 反转在前**：同一人群包的所有用户在 RowKey 上**物理连续**，扫描时只需设置 `[反转crowd_id + " "]` 到 `[反转crowd_id + " ÿ"]` 的起止 RowKey 即可一次定位，不需要回表、不需要 JOIN。

### 2.2 对应 crowd-api 实现

| 文件 | 路径 |
|------|------|
| Service 接口 | `db-course-crowd/src/main/java/com/db/course/crowd/service/CrowdQueryService.java` |
| HBase 实现 | `db-course-crowd/src/main/java/com/db/course/crowd/service/hbase/CrowdQueryServiceHBaseImpl.java` |
| Profile 配置 | `db-course-crowd/src/main/resources/application-hbase.yml`（`crowd.storage: hbase`） |

关键查询方法 `getCrowdById(crowdId, page, size)` 的核心是**两次 Scan**（计数 + 取页）：

```java
// 第一次 Scan：范围扫描统计总数
Scan countScan = new Scan();
countScan.withStartRow(startRow);          // [反转crowd_id + " "]
countScan.withStopRow(endRow);             // [反转crowd_id + " ÿ"]
countScan.setFilter(new PageFilter(page * size));  // 限制扫描行数

// 第二次 Scan：配合 PageFilter 取当前页
Scan scan = new Scan();
scan.withStartRow(startRow);
scan.withStopRow(endRow);
scan.setFilter(new PageFilter(size));
// 跳过 (page-1)*size 行后取 size 行
```

注意：HBase **没有 OFFSET 概念**，"翻页"靠的是 RowKey 范围 + `PageFilter` 限制返回行数，本质是顺序扫描 + 跳过——这是它与 MySQL 的根本区别。

### 2.3 设计点与局限

- **为什么用它**：人群包是典型的"按 crowd_id 取一大批 user_id"的场景。RowKey 前缀扫描让查询复杂度从 MySQL 的 `O(N)`（N = OFFSET 位置）降到 `O(log N + 命中行数)`，且**无 JOIN**。这是 [教程 7](07-storage-compare.md) 中 HBase 12ms vs MySQL 2340ms 加速 195× 的根因。
- **它的局限**：HBase 不支持多行事务，不能做 `UPDATE ... WHERE crowd_id = ?`（必须按 RowKey 单行 Put），更不能 JOIN。所以人群包的"元信息"（人群名、创建时间、规则）放在 MySQL 的 `t_crowd_meta` 表里——这是工业界"热数据 + 元数据分离"的标准做法。

---

## 3. MySQL — 业务/关系表

### 3.1 数据模型

MySQL 是经典行式关系表：行（row）+ 列（column）+ B+ 树二级索引。擅长 ACID 事务、JOIN、复杂 SQL 查询，是 OLTP 的事实标准。

本系统在 MySQL 中存了两类数据（库 `db_course_crowd_<sso>`）：

- **`t_crowd_user`**：人群包与用户的关联表（`(crowd_id, user_id, device_id, tags, add_time)`），作为 HBase 的"对照实验"。
- **`t_ad_creative`**：广告创意，其中 `content` / `targeting` / `stats` 是 **JSON 列**，作为 MongoDB 的"对照实验"。

### 3.2 对应 crowd-api 实现

| 角色 | Service 接口 | MySQL 实现 | Profile |
|------|-------------|-----------|---------|
| 人群包查询 | `CrowdQueryService` | `service/mysql/CrowdQueryServiceMysqlImpl.java` | `mysql` |
| 图查询（递归 CTE 模拟） | `GraphQueryService` | `service/mysql/GraphQueryServiceMysqlImpl.java` | `mysql-graph` |
| 广告创意（JSON 列） | `AdCreativeReadService` | `service/mysql/AdCreativeReadServiceMysqlImpl.java` | `mysql-json` |

人群包查询走 MyBatis Mapper 的标准分页：

```java
// CrowdQueryServiceMysqlImpl.java
int offset = (page - 1) * size;
List<CrowdUserVO> users = crowdMetaMapper.selectCrowdUsers(crowdId, offset, size);
long totalCount = crowdMetaMapper.countCrowdUsers(crowdId);
```

对应 SQL（语义）：

```sql
SELECT user_id, device_id, tags, add_time
FROM t_crowd_user
WHERE crowd_id = ?
ORDER BY user_id
LIMIT ? OFFSET ?;        -- OFFSET 大时需要先扫描跳过 N 行
```

### 3.3 设计点与局限

- **为什么用它**：业务表需要事务（下单、付款、人群包元数据写入）、需要 JOIN（人群包 JOIN 用户基础信息）、需要二级索引（按 advertiser_id 查广告）。这些 HBase 都做不了。
- **它的局限**：
  1. **`LIMIT/OFFSET` 在大偏移下退化为全表扫描**——MySQL 必须先扫描并丢弃前 `offset` 行才能取 `size` 行；HBase 靠 RowKey 范围扫描直接定位。
  2. **递归 CTE 深度爆炸**——见 §5.2，2 度还行，3 度就开始指数膨胀。
  3. **JSON 列每次取字段都要解析**——见 §5.3，MongoDB 原生 BSON 一次取出。

---

## 4. Neo4j — 用户-餐厅关系图

### 4.1 数据模型

Neo4j 是属性图（Property Graph）：**节点**（带 label 与属性）+ **关系**（带 type 与属性，有方向）。最关键的特性叫**索引邻接（index-free adjacency）**——每个节点直接物理存储指向邻居节点的指针，遍历一跳 = 跟着指针走一步 = `O(1)`，**不需要 JOIN、不需要全表扫描**。

本系统的图模型（schema 见 `config/neo4j-constraints.cypher`）：

```
节点:  (:User {user_id, device_id, city, cuisine_prefs})
       (:Restaurant {restaurant_id, name, cuisine_type, price_level})
       (:Cuisine {name}) (:Taste {name}) (:Scene {name})

关系:  (:User)-[:VIEWED {count, last_time}]->(:Restaurant)
       (:User)-[:ORDERED {count, total_spend, last_time}]->(:Restaurant)
       (:User)-[:PREFERS {weight}]->(:Cuisine)
       (:User)-[:CO_VISIT {common_restaurant, count}]->(:User)        ← 同店消费
       (:User)-[:CO_TASTE {similarity}]->(:User)                       ← 相似口味
```

`CO_VISIT` 与 `CO_TASTE` 是 N 度人群扩展的关键边——分别表示"在同一家餐厅下过单"和"口味标签相似"。

### 4.2 对应 crowd-api 实现

| 文件 | 路径 |
|------|------|
| Service 接口 | `db-course-crowd/src/main/java/com/db/course/crowd/service/GraphQueryService.java` |
| Neo4j 实现 | `db-course-crowd/src/main/java/com/db/course/crowd/service/neo4j/GraphQueryServiceNeo4jImpl.java` |
| Profile 配置 | `db-course-crowd/src/main/resources/application-neo4j.yml`（`neo4j.database: ref-graph`） |

N 度扩展的核心 Cypher（来自 `GraphQueryServiceNeo4jImpl.expandCrowd`）：

```cypher
MATCH (seed:User)-[:IN_CROWD]->(:Crowd {crowd_id: $seedCrowdId})
MATCH (seed)-[r:CO_VISIT*1..$depth]-(similar:User)        // 变长路径 *1..N
RETURN DISTINCT similar.user_id AS user_id,
              similar.device_id AS device_id
LIMIT $limit
```

`*1..$depth` 是 Cypher 的变长路径（variable-length path）语法——一行就能表达"1 到 N 度可达"，数据库引擎沿指针遍历。等价的 MySQL 需要 `WITH RECURSIVE` 递归 CTE，每次递归都要 JOIN 一次边表。

### 4.3 设计点与局限

- **为什么用它**：人群扩展（lookalike）天然是图问题——"和这群种子用户吃同一家店的人，还喜欢什么"。Neo4j 2 度扩展 ~5ms，MySQL 递归 CTE ~800ms，3 度开始 MySQL 几乎不可用（详见 [教程 6](06-neo4j-graph.md)）。
- **它的局限**：
  1. 不擅长全表扫描与聚合统计（数节点数 `COUNT(*)` 比关系表慢）。
  2. 社区版（Community Edition）是单机的，不支持水平分片——本系统学生私有 Neo4j 默认用 `neo4j` 数据库。
  3. 写入吞吐不如 HBase——所以图是**离线批量构建**的（见 [教程 10](10-bigdata-pipeline-walkthrough.md) 阶段 5 的 `neo4j-graph-build` workflow），不是实时写入。

---

## 5. MongoDB — 广告创意文档

### 5.1 数据模型

MongoDB 是文档数据库，存储单位是 BSON 文档（二进制 JSON）。一个广告创意连同所有嵌套内容、定向规则、统计指标存在**同一个文档**里，读取时一次查询全拿到，不需要 JOIN。

本系统的 `ad_creatives` 集合（库 `db_course_crowd`）：

```json
{
  "_id": ObjectId("..."),
  "ad_id": "ad_hdl_hotpot_promo_001",
  "advertiser_id": "adv_001",
  "campaign_id": "cmp_2026_06",
  "title": "海底捞夏日促销",
  "status": "active",
  "content": {
    "type": "banner",
    "text": "全场 8 折",
    "images": ["url1", "url2"],
    "landing_url": "https://..."
  },
  "targeting": {
    "crowd_ids": ["crowd_dinner_spicy_..."],
    "cities": ["上海", "杭州"]
  },
  "stats": { "impressions": 12345, "clicks": 678 }
}
```

### 5.2 对应 crowd-api 实现

| 文件 | 路径 |
|------|------|
| Service 接口 | `db-course-crowd/src/main/java/com/db/course/crowd/service/AdCreativeReadService.java` |
| Mongo 实现 | `db-course-crowd/src/main/java/com/db/course/crowd/service/mongo/AdCreativeReadServiceMongoImpl.java` |
| Profile 配置 | `db-course-crowd/src/main/resources/application-mongo.yml`（`mongodb.collection-ad-creatives: ad_creatives`） |

关键查询（来自 `AdCreativeReadServiceMongoImpl.getCreative`）：

```java
Document doc = adCreativeCollection
    .find(Filters.eq("ad_id", adId))     // BSON 等值过滤
    .first();                             // 一个文档 = 全部嵌套内容
```

分页查询走 `skip + limit + sort`：

```java
adCreativeCollection.find(Filters.eq("advertiser_id", advertiserId))
    .sort(Sorts.descending("create_time"))
    .skip((page - 1) * size)
    .limit(size);
```

### 5.3 设计点与局限

- **为什么用它**：广告创意的 schema 经常变（不同广告位字段不同），文档模型天然支持灵活 schema；嵌套内容一次读取无 JOIN，BSON 二进制格式反序列化比 MySQL JSON 文本解析更快。
- **它的局限**：
  1. 跨文档 JOIN 能力弱（`$lookup` 性能远不如 MySQL JOIN）。
  2. 4.0 之前不支持多文档事务；本系统作为读多写少的创意库，事务需求不强。
  3. 嵌套文档不能太大（MongoDB 单文档上限 16MB）。

---

## 6. 对比实验（step-by-step）

本节用前端"数据库后端选择器"做**同一业务**的多后端对比。**实验数据**：先用 [教程 8](08-data-generator.md) 的 data-generator 跑 `--profile lab`（50 万用户、7 天），再触发 [教程 10](10-bigdata-pipeline-walkthrough.md) 的批处理流水线生成人群包与图。

### 6.1 实验环境就绪检查

```bash
# 1. 公用层 4 个 crowd-api 实例全部健康（公用 ns 内）
for b in hbase mysql neo4j mongo; do
  echo -n "crowd-api-$b: "
  kubectl -n bigdata-infra-mxk exec deploy/crowd-api-$b -- \
    curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8081/actuator/health
done
# 期望: 4 个 200

# 2. 通过 nginx 网关验证 header 路由生效
curl -s -H "X-DB-Backend: hbase" https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/meta?page=1\&size=1 | head
curl -s -H "X-DB-Backend: mysql"  https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/meta?page=1\&size=1 | head
# 响应里 backend 字段应该分别是 "hbase" / "mysql"
```

### 6.2 实验一：人群包查询对比（HBase vs MySQL）

**业务操作**：在 crowd-frontend 选中一个人群包（如 `crowd_dinner_spicy_20260625_a3f2`），翻到第 5000 页（每页 100 条），看延迟与结果。

```bash
# 本地或集群内任一可访问 crowd-api 的位置
CROWD_ID=crowd_dinner_spicy_20260625_a3f2

# HBase 后端
time curl -s -H "X-DB-Backend: hbase" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/query?crowd_id=${CROWD_ID}&page=5000&size=100" \
  -o /tmp/hb.json -w "HTTP %{http_code}, 耗时 %{time_total}s\n"
python3 -c "import json;d=json.load(open('/tmp/hb.json'));print('backend=',d['data']['backend'],'count=',d['data']['user_count'])"

# MySQL 后端
time curl -s -H "X-DB-Backend: mysql" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/query?crowd_id=${CROWD_ID}&page=5000&size=100" \
  -o /tmp/my.json -w "HTTP %{http_code}, 耗时 %{time_total}s\n"
python3 -c "import json;d=json.load(open('/tmp/my.json'));print('backend=',d['data']['backend'],'count=',d['data']['user_count'])"
```

**前端对照**：在 crowd-frontend 顶部下拉分别选 HBase / MySQL，点同一个"查询"按钮，观察 Network 面板里 `/api/v1/crowd/query` 的 Timing。

**实验记录表**（请填写）：

| 后端 | page=1 size=100 延迟 | page=5000 size=100 延迟 | 结果一致性 | 现象解释 |
|------|---------------------|------------------------|-----------|---------|
| HBase |  ___ ms |  ___ ms |  ___ | RowKey 范围扫描，延迟与 page 几乎无关 |
| MySQL |  ___ ms |  ___ ms |  ___ | OFFSET 越大越慢（先扫描跳过 N 行） |

**分析要点**：
- HBase 延迟**不随 page 增长**——它直接定位 RowKey 范围。
- MySQL 延迟**线性甚至超线性增长**——`OFFSET 499900` 必须先扫描跳过 499900 行。
- 两者 `user_count` 应一致（数据源相同）；若不一致，检查 Spark `CrowdComputeJob` 是否同时写了 HBase 和 MySQL（默认写 HBase + Hive ADS，MySQL 走 `t_crowd_meta` 元数据，业务关联表 `t_crowd_user` 需额外回写）。

### 6.3 实验二：图扩展对比（Neo4j vs MySQL 递归 CTE）

**业务操作**：从一个种子人群包出发，做 1/2/3 度 N 度人群扩展。

```bash
# Neo4j 后端 - 2 度 CO_VISIT 扩展
time curl -s -X POST -H "X-DB-Backend: neo4j" \
  -H "Content-Type: application/json" \
  -d '{"seed_crowd_id":"crowd_dinner_spicy_20260625_a3f2","expand_depth":2,"expand_type":"co_visit","limit":500000}' \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/graph/expand" -o /tmp/n4j.json -w "耗时 %{time_total}s\n"

# MySQL-graph 后端 - 同样的 2 度
time curl -s -X POST -H "X-DB-Backend: mysql-graph" \
  -H "Content-Type: application/json" \
  -d '{"seed_crowd_id":"crowd_dinner_spicy_20260625_a3f2","expand_depth":2,"expand_type":"co_visit","limit":500000}' \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/graph/expand" -o /tmp/myg.json -w "耗时 %{time_total}s\n"
```

**逐深度记录表**（依次改 `expand_depth` 为 1/2/3，每次都跑两个后端）：

| 扩展深度 | Neo4j 延迟 | MySQL-graph 延迟 | 加速比 | 结果数量 |
|---------|-----------|------------------|-------|---------|
| 1 度 | ___ ms | ___ ms | ___ × | ___ |
| 2 度 | ___ ms | ___ ms | ___ × | ___ |
| 3 度 | ___ ms | ___ ms / 超时 | ___ × | ___ |

**分析要点**：
- 1 度差异不大（简单 JOIN MySQL 也能扛）。
- 2 度开始 MySQL 递归 CTE 需要把"种子→1 度邻居"再 JOIN 一次边表，热门餐厅导致笛卡尔积爆炸。
- 3 度 MySQL 几乎不可用，Neo4j 仍是几十毫秒——这就是**索引邻接**的威力：每跳 O(1)，深度只影响跳数。

!!! note "为什么 MySQL-graph 翻页/扩展有时返回 0 结果"
    `GraphQueryServiceMysqlImpl` 走 MyBatis 的 `recursiveGraphExpand`，依赖 `t_user_graph_edge` 边表存在。如果该表未灌数，会捕到异常并返回空列表（见源码 `try/catch (Exception e)` 分支）。做对比前先确认 `t_user_graph_edge` 已由 `neo4j-graph-build` 或回写作业填好。

### 6.4 实验三：广告创意读取对比（Mongo vs MySQL JSON）

**业务操作**：根据 `ad_id` 查询广告创意详情。

```bash
AD_ID=ad_hdl_hotpot_promo_001

# Mongo 后端
time curl -s -H "X-DB-Backend: mongo" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/v1/ad/creative?ad_id=${AD_ID}" \
  -o /tmp/mg.json -w "耗时 %{time_total}s\n"

# MySQL-json 后端
time curl -s -H "X-DB-Backend: mysql-json" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/v1/ad/creative?ad_id=${AD_ID}" \
  -o /tmp/mj.json -w "耗时 %{time_total}s\n"
```

**结果形态对比**：用 `python3 -m json.tool` 格式化两个响应，看字段嵌套是否一致。Mongo 直接返回嵌套对象；MySQL-json 把 JSON 列拆开后重组，**字段名与嵌套层级可能略有差异**（这正是文档模型 vs 关系模型的表达力差异）。

| 后端 | 单次延迟 | 嵌套结构 | 字段级更新能力 |
|------|---------|---------|---------------|
| Mongo | ___ ms | 原生嵌套（content 是子对象） | 支持 `$set: {content.text}` |
| MySQL-json | ___ ms | JSON_EXTRACT 拆出平铺字段 | 必须重写整个 JSON 列 |

### 6.5 实验四（综合）：同一看板切四种后端

在 crowd-frontend 的 Dashboard 页面：

1. 顶部下拉选 HBase → 刷新，记录"人群包查询"、"图表加载"、"导出"等模块的 Network Timing 总和。
2. 依次切 MySQL / Neo4j / Mongo，每个后端重复刷新 3 次取平均。

观察：**哪种后端在哪个模块最快？** 哪些模块的"结果字段"在不同后端下有差异（如 Neo4j 返回的扩展人群多了 `tags=["co_visit"]`，Mongo 返回的创意多了 `stats` 嵌套对象）？

---

## 7. 选型决策树

```
                  要存的数据是关系型业务表（订单/账户/配置）？
                  ├─ 是 ─→ 需要事务 + 复杂 JOIN + 二级索引？
                  │        ├─ 是 ─→ ✅ MySQL
                  │        └─ 否 ─→ 走右边
                  └─ 否 ─→ 主要访问模式是什么？
                            │
                            ├─ "按主键取一大批 ID"（人群包/画像宽表）
                            │   └─ ✅ HBase（RowKey 范围扫描）
                            │
                            ├─ "多跳关系遍历"（推荐/社交/风控）
                            │   └─ ✅ Neo4j（索引邻接，深度无关）
                            │
                            └─ "嵌套文档，schema 灵活"（创意/Catalog/内容）
                                └─ ✅ MongoDB（BSON 原生嵌套）
```

**反例（用错存储的代价，本系统故意演示）**：

| 业务 | 错误后端 | 表现 |
|------|---------|------|
| 千万级人群包分页 | MySQL | page=5000 时秒级延迟 |
| 3 度人群扩展 | MySQL 递归 CTE | 超时或 OOM |
| 嵌套广告创意 | MySQL JSON 列 | 每次取字段都解析，更新需重写整列 |
| 事务性下单 | HBase | 无法保证原子性（多行 Put 非事务） |

---

## 8. 进阶：MySQL 变体后端的子对比

本系统还提供了两个 MySQL 变体 profile，让你看"**用关系型硬模拟**"非关系型场景时的代价。

### 8.1 `mysql-graph`（递归 CTE 模拟图）vs Neo4j

`GraphQueryServiceMysqlImpl`（`@Profile("mysql-graph")`）用 MySQL 8.0 的 `WITH RECURSIVE` 在 `t_user_graph_edge` 邻接表上做图遍历。核心 SQL 语义（源码注释里给出）：

```sql
WITH RECURSIVE graph_traversal AS (
    -- 种子：种子人群包里的用户
    SELECT cu.user_id, 0 AS current_depth
    FROM t_crowd_user cu
    WHERE cu.crowd_id = ?
    UNION DISTINCT
    -- 递归：沿边扩展
    SELECT e.user_b AS user_id, gt.current_depth + 1
    FROM graph_traversal gt
    JOIN t_user_graph_edge e ON e.user_a = gt.user_id
    WHERE gt.current_depth < ?     -- 深度上限
)
SELECT DISTINCT user_id FROM graph_traversal WHERE current_depth > 0 LIMIT ?;
```

**对比 Neo4j**：每次递归都要 JOIN 一次边表，深度 N 就 JOIN N 次，热门节点（高频餐厅）的邻居膨胀成笛卡尔积。Neo4j 靠"邻居指针"直接跳，深度只增加跳数。

**何时仍选 mysql-graph**：图规模小（百万节点以内）、深度浅（≤2 度）、且不想引入新中间件——递归 CTE 在小图上和 Neo4j 差距不大，且能复用 MySQL 的事务与生态。

### 8.2 `mysql-json`（JSON 列）vs Mongo

`AdCreativeReadServiceMysqlImpl`（`@Profile("mysql-json")`）把整个创意文档存进 MySQL 8.0 的 JSON 列，用 `JSON_EXTRACT` 取字段。核心 SQL 语义：

```sql
SELECT
  ad_id, advertiser_id, title,
  JSON_EXTRACT(content,  '$.type')         AS content_type,
  JSON_EXTRACT(content,  '$.text')         AS content_text,
  JSON_EXTRACT(content,  '$.images')       AS content_images,
  JSON_EXTRACT(targeting, '$.crowd_ids')   AS target_crowd_ids,
  JSON_EXTRACT(stats,    '$.impressions')  AS impressions
FROM t_ad_creative
WHERE ad_id = ?;
```

**对比 Mongo**：
- **存储**：MySQL JSON 列也是二进制（不是文本），但每次 `JSON_EXTRACT` 仍需解析定位字段；MongoDB BSON 直接反序列化为文档对象。
- **更新**：MySQL 必须重写整个 JSON 列（即使只改一个字段）；Mongo 支持 `db.coll.update({_id:...}, {$set:{"content.text":"..."}})` 字段级更新。
- **查询表达力**：Mongo 的聚合管道（`$group`/`$unwind`/`$lookup`）对嵌套数组操作更自然；MySQL 的 `JSON_TABLE` 较繁琐。

**何时仍选 mysql-json**：数据已经住在 MySQL（如订单+创意同库）、事务一致性要求高、嵌套层数浅（≤2 层）——可以省一套中间件。

---

## 9. 进阶：每种数据库的"它做不好的事"

理解一种数据库的最好方式之一，是看它**做不好的事**。

| 数据库 | 做不好的事 | 原因 | 本系统如何规避 |
|--------|-----------|------|--------------|
| HBase | 多行事务、JOIN、二级索引 | 只有 RowKey 一个索引，无关系代数 | 元数据放 MySQL，只用 HBase 做"按 crowd_id 取 ID 列表" |
| MySQL | 千万级 OFFSET 分页、深层递归 CTE | B+ 树叶子链表扫描，递归每层 JOIN | 大数据量场景切到 HBase/Neo4j |
| Neo4j | 全表 COUNT、水平扩展（社区版） | 单机存储，无 MapReduce 能力 | 离线 Spark 算完再 BulkLoad 进图 |
| MongoDB | 跨文档 JOIN、分布式事务（4.x 前） | 文档模型无关系代数 | 创意库只读，无跨文档一致性需求 |

---

## 10. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| 切换前端下拉后延迟无变化 | nginx 未按 header 路由 | 检查 `deploy/k8s/nginx-strategy/` 的 `map $http_x_db_backend`；浏览器 DevTools 看 Request Headers 是否带 `X-DB-Backend` |
| Neo4j 后端返回空 | 图未构建 | 跑 `neo4j-graph-build` workflow（见 [教程 10](10-bigdata-pipeline-walkthrough.md) 阶段 5） |
| Mongo 后端连不上学生私有实例 | crowd-api-mongo 默认连公用 Mongo | 改 `crowd-api-mongo` 的 `MONGODB_URI` 指向学生 ns FQDN（见 [连接串](../deployment/connection-strings.md#4-学生独立-ns-中间件连接串)） |
| MySQL-graph 报"表不存在" | `t_user_graph_edge` 未灌数 | 由 `neo4j-graph-build` 同时回写，或手动从 CO_VISIT 关系导出 |
| HBase 查询返回 0 | RowKey 前缀对不上 | 确认 `reverseCrowdId()` 与 Spark `CrowdComputeJob` 写入的 RowKey 反转规则一致 |

---

## 下一步

完成数据库对比实验后，进入 [教程 10: 大数据全流程实操](10-bigdata-pipeline-walkthrough.md) 把数据从生成到人群包的端到端流程跑通，看每种数据库的数据是**怎么被生产出来的**。

---

Co-Authored-By: Claude <noreply@anthropic.com>
