# 实验 5：存储后端性能对比 ⭐ 核心实验

> 这是整个平台的**教学目标所在**：同一个业务请求，切到不同数据库后端，看延迟和表达力的差异。本课程的全部基建（双系统解耦、Lambda 管道、Spark/Flink/HBase/Neo4j/MongoDB）都是为这一组对比铺的路。

---

## 1. 实验目标与观察点

**目标**：用**同一个 API 请求**，通过三维请求头（`X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`）切换底层存储，亲测 3 类业务场景在专用后端与 MySQL 变体之间的延迟差异，并直接从响应头 `X-Latency-Ms` 读出延迟做对比。

**观察点**：

| 场景 | 切换的两端 | 你要看的事 |
|------|-----------|-----------|
| 人群包查询 | `hbase` ↔ `mysql` | RowKey 范围扫描 vs `LIMIT/OFFSET` 分页，谁先返回 |
| 图扩展 N 度 | `neo4j` ↔ `mysql-graph` | 多跳遍历：索引邻接 vs 递归 CTE 自 JOIN 爆炸 |
| 广告创意读取 | `mongo` ↔ `mysql-json` | 嵌套文档：BSON 一次读出 vs `JSON_EXTRACT` 解析 |

---

## 2. 背景与 I/O

架构一句话：埋点流 → Flink 实时 → Spark 批处理计算人群包/图/广告 → 写入多后端 → **单一 `crowd-api` 实例**按请求头读取。完整链路见 [数据流全景](../architecture/data-flow.md)。

**本实验 I/O**：

- **输入**：你（学生）发的 HTTP 请求 + 一个真实的 `crowd_id` / `ad_id`
- **输出**：填一张「场景 × 后端」的延迟对比表 + 几条思考结论

**学生不做的事**：不部署、不打包。`crowd-api` 实例由 Helm prod profile 部署一次，**运行时切后端不再靠多实例 + nginx**——后端选择已下沉到**应用层拦截器**：

- 平台只跑一个 `crowd-api`，nginx 只做转发。
- 服务实现用 `@StorageBackend("hbase"/"mysql"/"neo4j"/"mysql-graph"/"mongo"/"mysql-json")` 激活（**不是** `@Profile`）。
- `StorageBenchmarkInterceptor` 对每个请求按 **crowd / graph / ad 三维** 解析后端，优先级为：
  1. 显式请求头 `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`（**临时覆盖**，仅本请求生效）
  2. 该学生默认（Redis `storage:default:<sid>:<dim>`，需带 `X-Student-Id`）
  3. 公共默认（Redis `storage:default:<dim>`）
  4. 兜底：`crowd=hbase / graph=neo4j / ad=mongo`
- 解析结果写进 `StorageContext`，本次选中的实现被调用。
- **【关键教学点】** 每个响应都带 `X-Backend`（命中后端）+ `X-Latency-Ms`（延迟，毫秒）响应头，日志里也会打 `[BENCHMARK] backend=.. latency_ms=..`。你**直接从响应头读延迟**即可做对比，无需计时。

> 旧的「4 个 crowd-api 实例 + nginx 按 `X-DB-Backend` map 路由」模型已废弃（`crowd-api-backends.yaml` 已删）。本实验严格按新模型做。

### 2.1 三维 × 两后端的对应关系

平台共 6 个后端标识，对应 3 个服务接口的三维对比：

| 维度 | 服务接口 | 快（专用） | 慢（MySQL 变体） | 擅长 / 不擅长 |
|------|---------|----------|----------------|--------------|
| crowd | CrowdQueryService | `hbase` | `mysql` | HBase 宽表 RowKey 扫描 / 不擅长大 OFFSET |
| graph | GraphQueryService | `neo4j` | `mysql-graph` | Neo4j 索引邻接多跳 / 递归 CTE 笛卡尔积爆炸 |
| ad | AdCreativeReadService | `mongo` | `mysql-json` | MongoDB 嵌套文档一次读出 / JSON_EXTRACT 每次解析 |

每个后端值都由对应实现类上的 `@StorageBackend("...")` 激活，运行时全部 bean 同时存在，按请求头选其一调用。

---

## 3. 你的代码任务

写一个 shell 脚本，对**同一组业务参数**循环切换后端、从响应头读出 `X-Latency-Ms` 记录。下面是骨架，**你需要补全标记为 `# TODO: 你来填` 的部分**。

```bash
#!/usr/bin/env bash
# backend-compare.sh —— 同一业务、切后端、读 X-Latency-Ms 响应头记延迟
# 用法: ./backend-compare.sh
set -euo pipefail

CROWD_API="${CROWD_API:-https://crowd.cdp.bbt.sspu.edu.cn}"
STUDENT_ID="${STUDENT_ID:-你的学号}"          # TODO: 换成你的 student-id
# TODO: 换成你 student-id 对应的真实业务 ID (由数据生成器产出)
CROWD_ID="crowd_dinner_spicy_20260625_a3f2"
AD_ID="ad_hdl_hotpot_promo_001"

# 计时函数：发请求，从响应头 grep X-Backend 与 X-Latency-Ms。
# 参数： $1=header 名(如 X-Crowd-Backend)  $2=后端值  $3=URL
time_request () {
  local hdr="$1" backend="$2" url="$3"
  # 用 -D - 把响应头 dump 到 stdout, -o /dev/null 丢弃 body
  local out
  out=$(curl -sD - -o /dev/null \
          -H "X-Student-Id: ${STUDENT_ID}" \
          -H "${hdr}: ${backend}" \
          "${url}")
  # TODO: 你来填 —— 从 $out 里解析 X-Backend 与 X-Latency-Ms 两行
  #       提示: grep -i '^x-backend:' / '^x-latency-ms:' 然后 cut/awk 取值
  local hit_backend latency_ms
  hit_backend=""   # TODO
  latency_ms=""    # TODO
  printf "%-12s  hit=%-10s  latency=%sms\n" "$backend" "$hit_backend" "$latency_ms"
}

echo "===== 维度 1: 人群包查询  GET /api/crowd/{crowdId}  (X-Crowd-Backend) ====="
for b in hbase mysql; do
  time_request "X-Crowd-Backend" "$b" "${CROWD_API}/api/crowd/${CROWD_ID}?page=1&size=1000"
done

echo "===== 维度 2: 图查询  GET /api/crowd/list (X-Graph-Backend, 仅查延迟) ====="
# 注: N 度扩展请用 DolphinScheduler 的 crowd-expand workflow, 见 §5.3 C2 说明。
for b in neo4j mysql-graph; do
  time_request "X-Graph-Backend" "$b" "${CROWD_API}/api/crowd/list"
done

echo "===== 维度 3: 广告创意  GET /api/ad/creative/{adId}  (X-Ad-Backend) ====="
for b in mongo mysql-json; do
  time_request "X-Ad-Backend" "$b" "${CROWD_API}/api/ad/creative/${AD_ID}"
done

echo "===== 彩蛋: 进程内基准  GET /api/benchmark/crowd-query ====="
# 单实例同时持有 hbase + mysql 两个 CrowdQueryService bean,
# BenchmarkController 用 getBeansOfType() 一次性对比, 不需要请求头。
curl -s "${CROWD_API}/api/benchmark/crowd-query?crowd_id=${CROWD_ID}&page=1&size=1000" \
  | python3 -m json.tool
```

> 端点都不带 `/api/v1` 前缀（那是 dining-api 的）。所有路径已在源码核对：`CrowdController` (`/api/crowd`)、`GraphController` (`/api/crowd/graph`)、`AdController` (`/api/ad`)、`BenchmarkController` (`/api/benchmark`)、`AdminController` (`/api/admin`)。

### 3.1 自检（参考答案，像实验 3 那样）

| 检查项 | 参考实现 |
|--------|---------|
| 从 dump 头取 `X-Backend` | `hit_backend=$(printf '%s\n' "$out" \| grep -i '^x-backend:' \| tr -d '\r' \| cut -d: -f2 \| xargs)` |
| 从 dump 头取 `X-Latency-Ms` | `latency_ms=$(printf '%s\n' "$out" \| grep -i '^x-latency-ms:' \| tr -d '\r' \| cut -d: -f2 \| xargs)` |
| 三维 header 名 | crowd 用 `X-Crowd-Backend`，graph 用 `X-Graph-Backend`，ad 用 `X-Ad-Backend` |
| 必带的身份头 | 每个请求都要 `-H "X-Student-Id: ${STUDENT_ID}"`（否则拦截器走公共默认，验证不了你设的默认） |

---

## 4. 运行与验证

**前置**：环境已预部署，单一 `crowd-api` 实例健康（前端能正常打开即代表通）。

```bash
# 1. 健康检查 + 直接读响应头验证后端路由
# 默认 (走该学生默认或公共默认):
curl -sD - -o /dev/null -H "X-Student-Id: $STUDENT_ID" \
  https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
# 强制走 mysql:
curl -sD - -o /dev/null -H "X-Student-Id: $STUDENT_ID" -H "X-Crowd-Backend: mysql" \
  https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
#   上面两次响应头里 X-Backend 应分别是 hbase (默认) 和 mysql (覆盖), X-Latency-Ms 给出延迟。
```

```bash
# 2. 跑你补全的脚本
chmod +x backend-compare.sh && ./backend-compare.sh
```

**预期输出形态**（数值是示意，量级参考 [data-flow.md 多后端延迟对比段](../architecture/data-flow.md)，以你实测为准）：

```
===== 维度 1: 人群包查询  GET /api/crowd/{crowdId} =====
hbase          hit=hbase       latency=12ms
mysql          hit=mysql       latency=2340ms
===== 维度 2: 图查询  GET /api/crowd/list =====
neo4j          hit=neo4j       latency=8ms
mysql-graph    hit=mysql-graph latency=185ms
===== 维度 3: 广告创意  GET /api/ad/creative/{adId} =====
mongo          hit=mongo       latency=5ms
mysql-json     hit=mysql-json  latency=32ms
```

**另外两种对比方式**：

```bash
# A. 进程内自动对比: 一次性跨后端
curl -s "https://crowd.cdp.bbt.sspu.edu.cn/api/benchmark/crowd-query?crowd_id=$CROWD_ID&page=1&size=1000" \
  | python3 -m json.tool
#   返回 JSON 里 benchmarks[] 含每个 CrowdQueryService 实现的 latencyMs,
#   summary 里直接给 hbase_vs_mysql_speedup 倍率。

# B. 前端"数据库后端选择器" (DbBackendTabs.vue):
#   点快/慢侧会 POST /api/admin/storage-default, 把该学生默认后端写进 Redis
#   (storage:default:<sid>:<dim>), 之后再刷新页面, 所有请求都走新默认后端。
#   也可以像本实验一样, 用单请求的 X-Crowd-Backend 等 header 临时覆盖, 不改默认。
```

**验证通过的标志**：

- 三个维度的 6 次请求全部返回 `200`，`X-Backend` 响应头与你在请求头里指定的后端值**一致**（说明路由生效）
- 专用后端（hbase / neo4j / mongo）在对应维度的 `X-Latency-Ms` 都比 MySQL 变体**明显更小**
- `/api/benchmark/crowd-query` 返回 JSON 里能看到 `hbase` 和 `mysql` 两项的对比明细 + `speedup` 倍率

**常见问题**：

| 现象 | 原因 | 处理 |
|------|------|------|
| `X-Backend` 永远是 `hbase` | 没带 `X-Student-Id`，走公共默认 | 加 `-H "X-Student-Id: $STUDENT_ID"`；或显式 `-H "X-Crowd-Backend: mysql"` 覆盖 |
| `mysql-graph` 报「表不存在」 | `t_user_graph_edge` 未灌数 | 在 DolphinScheduler 跑 `neo4j-graph-build` workflow（把边镜像到该表） |
| `neo4j` 维度的 `X-Backend` 对但 `/api/crowd/graph/expand` 返回空 | 见 §5.3 C2 已知限制 | N 度扩展计时请用 DS 的 `crowd-expand` workflow（`CrowdExpandProcedure`），或本实验只做 graph 维度的查询延迟对比 |
| `hbase` 返回空 | RowKey 前缀对不上或数据未灌 | 先跑 `crowd-compute` workflow 写入 `crowd:<id>_packet` |

---

## 5. 观察与思考

### 5.1 填表：场景 × 后端

把你的实测（从 `X-Latency-Ms` 读）填进去，并在「表达力」栏写出该后端写这个查询时**最别扭**的地方：

| 场景 | 后端标识(@StorageBackend) | 实测延迟 | 该后端的优势 | 该后端的别扭处 |
|------|--------------------------|---------|------------|--------------|
| 人群包查询 | `hbase` | _____ ms | RowKey 范围扫描，O(log N) 定位 | 无二级索引，按非 RowKey 字段筛选做不到 |
| 人群包查询 | `mysql` | _____ ms | SQL 灵活：`WHERE tags LIKE ...` 随手写 | `OFFSET 500000` 要先扫 50 万行再跳过 |
| 图查询/扩展 | `neo4j` | _____ ms | `[:CO_VISIT*1..2]` 一句话表达变长路径 | 全表 COUNT 慢、Community 版单节点 |
| 图查询/扩展 | `mysql-graph` | _____ ms | 递归 CTE 是标准 SQL，可读 | 每深一层自 JOIN `t_user_graph_edge`，热门节点笛卡尔积爆炸 |
| 广告创意 | `mongo` | _____ ms | 嵌套文档一次磁盘 I/O 读出 | 跨文档 JOIN 弱（`$lookup` 慢） |
| 广告创意 | `mysql-json` | _____ ms | 与业务表共享事务一致性 | `JSON_EXTRACT(creative_data,'$.elements[0].text')` 每次都要解析 JSON 文本 |

### 5.2 思考题（核心）

回答这 3 题，就是把全课的「为什么」串起来的过程：

1. **为什么 HBase 擅长人群包查询，却不擅长图扩展？**
   提示：HBase 的 RowKey 设计 `reversed(crowd_id) + \x00 + reversed(user_id)` 让同一人群的用户物理连续——但图扩展要在用户之间反复跳转，HBase 没有索引邻接，每次跳转都是一次新的 RegionServer 定位。

2. **为什么 Neo4j 擅长多跳遍历，却不如 MySQL 灵活做聚合？**
   提示：Neo4j 每个节点存邻居指针，遍历是 O(1) 跳转；但全表 COUNT / GROUP BY 要扫所有节点，没有关系型那种基于代价的聚合优化器和列存加速。

3. **为什么 MySQL 用 `JSON_EXTRACT` 存广告创意，性能上打不过 MongoDB？**
   提示：MySQL 的 JSON 列是文本字段，每次提取嵌套值都要解析整段 JSON；MongoDB 的 BSON 是二进制结构，字段偏移量预存，嵌套再深也是一次读取。代价是 MongoDB 失去了跨文档事务的便利。

> 想自己画一张选型决策树？回到本实验 §5.1 的对比表，把每个维度的「优势/别扭处」抽出来当分支条件即可——什么场景下你应该**接受 MySQL 的慢**（运维成本、团队技能、数据规模、事务需求），而不是上专用数据库。

### 5.3 关于 graph 维度 N 度扩展计时的说明（C2 已知限制）

`POST /api/crowd/graph/expand`（`GraphQueryServiceNeo4jImpl`）当前用 `(:User)-[:IN_CROWD]->(:Crowd)` 定位种子人群，但 `GraphBuildJob` 还没建 `:IN_CROWD` / `:Crowd` 这两类节点/关系，所以**该端点目前返回空**。在本实验里：

- graph 维度的「**查询延迟**」对比（`X-Graph-Backend` + `X-Latency-Ms`）**可以正常做**；
- 真正的 N 度**扩展计时**，请用 DolphinScheduler 的 `crowd-expand` workflow（`CrowdExpandProcedure`），或直接放到[实验 6](06-graph-and-rec.md) 去做。

---

## 下一步

理解了「为什么切后端会有性能差」之后，进入：

- [实验 6：图扩展与协同过滤](06-graph-and-rec.md) —— 深入 Neo4j 图模型、Cypher 变长路径，以及 ALS 协同过滤
- [实验 4：批处理管道 (Spark)](04-spark-pipeline.md) —— 端到端走通数据生成 → Spark 计算人群包/图/广告 → 多后端写入（本实验对比的这些后端，数据从哪来）
