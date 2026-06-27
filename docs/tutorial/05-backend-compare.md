# 实验 5：存储后端性能对比 ⭐ 核心实验

> 这是整个平台的**教学目标所在**：同一个业务请求，切到不同数据库后端，看延迟和表达力的差异。本课程的全部基建（双系统解耦、Lambda 管道、Spark/Flink/HBase/Neo4j/MongoDB）都是为这一组对比铺的路。

---

## 1. 实验目标与观察点

**目标**：用**同一个 API 请求**，通过 `X-DB-Backend` 请求头切换底层存储，亲测 4 类业务场景在 6 个 profile 下的延迟差异，并理解"专用数据库为何在该场景快、关系型为何慢"。

**观察点**：

| 场景 | 切换的两端 | 你要看的事 |
|------|-----------|-----------|
| 人群包查询 | `hbase` vs `mysql` | RowKey 范围扫描 vs `LIMIT/OFFSET` 分页，谁先返回 |
| 图扩展 N 度 | `neo4j` vs `mysql-graph` | 多跳遍历：索引邻接 vs 递归 CTE 自 JOIN 爆炸 |
| 广告创意读取 | `mongo` vs `mysql-json` | 嵌套文档：BSON 一次读出 vs `JSON_EXTRACT` 解析 |
| 个性化推荐 | `hbase` vs `mysql` | 单点查：HBase Get vs MySQL `WHERE` |

---

## 2. 背景与 I/O

架构一句话：埋点流 → Flink 实时 → Spark 批处理计算人群包/图/推荐/广告 → 写入多后端 → `crowd-api` 按 `X-DB-Backend` header 路由到对应实例读取。完整链路见 [数据流全景](../architecture/data-flow.md)。

**本实验 I/O**：

- **输入**：你（学生）发的 HTTP 请求 + 一个真实的 `crowd_id` / `ad_id` / `user_id`
- **输出**：填一张「场景 × 后端」的延迟对比表 + 几条思考结论

**学生不做的事**：不部署、不打包。4 个 `crowd-api` 实例由 CI 自动构建并部署到集群，每个实例启动时激活一组覆盖全 4 接口的 profile 组合，运行时不可切换——"切后端"靠前端下拉框注入 header + nginx 路由实现。

### 2.1 6 个 profile 与 4 个实例（地面真相）

平台共 6 个 profile，对应 4 个服务接口：

| Profile | 服务接口 | 后端存储 | 擅长 / 不擅长 |
|---------|---------|---------|--------------|
| `hbase` | CrowdQueryService / RecQueryService | HBase 宽表 | 擅长海量窄查询 / 不擅长多条件筛选 |
| `mysql` | CrowdQueryService / RecQueryService | MySQL | 擅长灵活过滤聚合 / 不擅长大 OFFSET |
| `neo4j` | GraphQueryService | Neo4j 属性图 | 擅长多跳遍历 / 不擅长全表统计 |
| `mysql-graph` | GraphQueryService | MySQL 递归 CTE | 擅长 SQL 表达 / 不擅长深跳（笛卡尔积爆炸） |
| `mongo` | AdCreativeReadService | MongoDB 文档 | 擅长灵活 schema / 不擅长跨文档 JOIN |
| `mysql-json` | AdCreativeReadService | MySQL JSON 列 | 擅长事务一致性 / 不擅长嵌套解析 |

集群部署了 **4 个自洽的 crowd-api 实例**（每个实例 4 个接口各注入 1 个 bean），见 `deploy/k8s/nginx-strategy/strategy-nginx-deploy.yaml:81-90`：

| 实例 | 激活 profile | 提供的 6 个 header 值 |
|------|------------|---------------------|
| `crowd-api-hbase-svc` | `prod,hbase,neo4j,mongo` | `hbase` / `neo4j` / `mongo`（默认） |
| `crowd-api-mysql-svc` | `prod,mysql,neo4j,mongo` | `mysql` |
| `crowd-api-mysql-graph-svc` | `prod,hbase,mysql-graph,mongo` | `mysql-graph` |
| `crowd-api-mysql-json-svc` | `prod,hbase,neo4j,mysql-json` | `mysql-json` |

> `neo4j` 和 `mongo` 两个 header 值都别名路由到 `crowd-api-hbase-svc`——它们没有独立实例，而是 hbase 实例内的二级 profile。前端「数据库后端」选择器 → axios 注入 `X-DB-Backend` header → nginx 按 `$http_x_db_backend` 映射到对应实例。

---

## 3. 你的代码任务

任务很轻，偏观察：写一个 shell 脚本，对**同一组业务参数**循环切换后端、记录每次请求的延迟。下面是骨架，**你需要补全标记为 `# TODO` 的部分**。

```bash
#!/usr/bin/env bash
# backend-compare.sh —— 同一业务、切后端、记延迟
# 用法: ./backend-compare.sh
set -euo pipefail

CROWD_API="${CROWD_API:-https://crowd.cdp.bbt.sspu.edu.cn}"
# TODO:换成你的 student-id 对应的真实业务 ID(由数据生成器产出)
CROWD_ID="crowd_dinner_spicy_20260625_a3f2"
SEED_CROWD_ID="$CROWD_ID"
AD_ID="ad_hdl_hotpot_promo_001"
USER_ID="u_B4E3A1D02C05"

# 计时函数:打印 HTTP 状态码 + 总耗时(秒)
time_request () {
  local backend="$1" method="$2" url="$3" data="${4:-}"
  local opts=(-s -o /dev/null -w "%{http_code} %{time_total}")
  opts+=(-H "X-DB-Backend: ${backend}")
  if [[ -n "$data" ]]; then
    opts+=(-H "Content-Type: application/json" -d "$data")
  fi
  # TODO:补全 —— 用 curl -X $method "${opts[@]}" "$url" 发请求,
  #       解析输出为 status 和 elapsed,格式化为 "$backend  $status  ${elapsed}s"
  printf "%-14s %s\n" "$backend" "$(...)"
}

echo "===== 场景 1: 人群包查询  GET /api/crowd/{id} ====="
for b in hbase mysql; do
  time_request "$b" GET "${CROWD_API}/api/crowd/${CROWD_ID}?page=1&size=1000"
done

echo "===== 场景 2: 图 N 度扩展  POST /api/crowd/graph/expand ====="
PAYLOAD="{\"seed_crowd_id\":\"${SEED_CROWD_ID}\",\"expand_depth\":2,\"expand_type\":\"co_visit\"}"
for b in neo4j mysql-graph; do
  time_request "$b" POST "${CROWD_API}/api/crowd/graph/expand" "$PAYLOAD"
done

echo "===== 场景 3: 广告创意读取  GET /api/ad/creative/{adId} ====="
for b in mongo mysql-json; do
  time_request "$b" GET "${CROWD_API}/api/ad/creative/${AD_ID}"
done

echo "===== 场景 4: 个性化推荐  GET /api/rec/{userId} ====="
for b in hbase mysql; do
  time_request "$b" GET "${CROWD_API}/api/rec/${USER_ID}?limit=20"
done

echo "===== 彩蛋: 进程内基准  GET /api/benchmark/crowd-query ====="
# 这个端点永远走 hbase 实例(多 profile 同时激活),BenchmarkController
# 在进程内 getBeansOfType() 发现所有 CrowdQueryService 一次性对比。
curl -s "${CROWD_API}/api/benchmark/crowd-query?crowd_id=${CROWD_ID}&page=1&size=1000" \
  | python3 -m json.tool
```

> 端点都不带 `/api/v1` 前缀（那是 dining-api 的）。所有路径已在源码核对：
> `CrowdController` (`/api/crowd`)、`GraphController` (`/api/crowd/graph`)、`AdController` (`/api/ad`)、`RecommendController` (`/api/rec`)、`BenchmarkController` (`/api/benchmark`)。

如果你更想用前端观察：打开 crowd-frontend，右上角「数据库后端」下拉框选不同值，刷新同一页面，浏览器 DevTools 的 Network 面板就能看到每个请求的耗时——本质就是 axios 帮你注入了 `X-DB-Backend` header。

---

## 4. 运行与验证

**前置**：环境已预部署，4 个 crowd-api 实例健康（前端能正常打开即代表通）。

```bash
# 1. 健康检查(任选其一)
curl -s https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list | head
curl -s -H "X-DB-Backend: mysql" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list | head

# 2. 跑你补全的脚本
chmod +x backend-compare.sh && ./backend-compare.sh
```

**预期输出形态**（数值是示意，量级参考 [data-flow.md 多后端延迟对比段](../architecture/data-flow.md)，以你实测为准）：

```
===== 场景 1: 人群包查询 =====
hbase          200  0.012s
mysql          200  2.340s
===== 场景 2: 图 N 度扩展 =====
neo4j          200  0.005s
mysql-graph    200  0.800s
===== 场景 3: 广告创意读取 =====
mongo          200  0.005s
mysql-json     200  0.032s
===== 场景 4: 个性化推荐 =====
hbase          200  0.002s
mysql          200  0.050s
```

**验证通过的标志**：

- 4 个场景的 8 次请求全部返回 `200`
- 专用后端（hbase / neo4j / mongo）在对应场景都比 mysql 变体明显更快
- `/api/benchmark/crowd-query` 返回 JSON 里能看到 `hbase` 和 `mysql` 两项 backend 的对比明细

**常见问题**：

| 现象 | 原因 | 处理 |
|------|------|------|
| `mysql-graph` 报「表不存在」 | `t_user_graph_edge` 未灌数 | 先在 DolphinScheduler 跑 `neo4j-graph-build` workflow（阶段 9 会镜像边到该表） |
| `neo4j` 返回空 | 图未构建 | 同上，先跑 `neo4j-graph-build` |
| `hbase` 返回空 | RowKey 前缀对不上或数据未灌 | 先跑 `crowd-compute` workflow 写入 `crowd:<id>_packet` |
| 切换后端无响应 | 对应实例未健康 | 找老师检查 `crowd-api-<backend>-svc` |

---

## 5. 观察与思考

### 5.1 填表：场景 × 后端

把你的实测填进去，并在「表达力」栏写出该后端写这个查询时**最别扭**的地方：

| 场景 | 后端 | 实测延迟 | 该后端的优势 | 该后端的别扭处 |
|------|------|---------|------------|--------------|
| 人群包查询 | hbase | _____ ms | RowKey 范围扫描，O(log N) 定位 | 无二级索引，按非 RowKey 字段筛选做不到 |
| 人群包查询 | mysql | _____ ms | SQL 灵活：`WHERE tags LIKE ...` 随手写 | `OFFSET 500000` 要先扫 50 万行再跳过 |
| 图 2 度扩展 | neo4j | _____ ms | `[:CO_VISIT*1..2]` 一句话表达变长路径 | 全表 COUNT 慢、Community 版单节点 |
| 图 2 度扩展 | mysql-graph | _____ ms | 递归 CTE 是标准 SQL，可读 | 每深一层自 JOIN `t_user_graph_edge`，热门节点笛卡尔积爆炸 |
| 广告创意 | mongo | _____ ms | 嵌套文档一次磁盘 I/O 读出 | 跨文档 JOIN 弱（`$lookup` 慢） |
| 广告创意 | mysql-json | _____ ms | 与业务表共享事务一致性 | `JSON_EXTRACT(creative_data,'$.elements[0].text')` 每次都要解析 JSON 文本 |
| 推荐 | hbase | _____ ms | 按 user_id 单点 Get，亚毫秒 | 只能整行读，无法做联合索引 |
| 推荐 | mysql | _____ ms | `WHERE user_id=? ORDER BY rank` 标准写法 | 千万级 `ads_als_rec` 表点查仍要走索引 |

### 5.2 思考题（核心）

回答这 4 题，就是把全课的「为什么」串起来的过程：

1. **为什么 HBase 擅长人群包查询，却不擅长图扩展？**
   提示：HBase 的 RowKey 设计 `reversed(crowd_id) + \x00 + reversed(user_id)` 让同一人群的用户物理连续——但图扩展要在用户之间反复跳转，HBase 没有索引邻接，每次跳转都是一次新的 RegionServer 定位。

2. **为什么 Neo4j 擅长多跳遍历，却不如 MySQL 灵活做聚合？**
   提示：Neo4j 每个节点存邻居指针，遍历是 O(1) 跳转；但全表 COUNT / GROUP BY 要扫所有节点，没有关系型那种基于代价的聚合优化器和列存加速。

3. **为什么 MySQL 用 `JSON_EXTRACT` 存广告创意，性能上打不过 MongoDB？**
   提示：MySQL 的 JSON 列是文本字段，每次提取嵌套值都要解析整段 JSON；MongoDB 的 BSON 是二进制结构，字段偏移量预存，嵌套再深也是一次读取。代价是 MongoDB 失去了跨文档事务的便利。

4. **如果让你给一个新业务选数据库，你的决策树是什么？**
   参考 [教程 2 的选型决策树](05-backend-compare.md)，结合本实验的实测，写出你自己的版本。重点回答：什么场景下你应该**接受 MySQL 的慢**，而不是上专用数据库？（提示：运维成本、团队技能、数据规模、事务需求。）

---

## 下一步

理解了「为什么切后端会有性能差」之后，进入：

- [实验 6：图扩展与协同过滤](06-graph-and-rec.md) —— 深入 Neo4j 图模型与 Cypher 变长路径
- [实验 3：大数据全流程实操](04-spark-pipeline.md) —— 端到端走通数据生成 → Spark → 多后端写入
