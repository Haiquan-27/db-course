# 实验1 全貌与数据集

## 这一版系统和上一版的区别

这一版**不是**"自己造模拟数据、跑一个点餐系统"。它是一座**数据集驱动的用户行为分析平台**：
数据来自 Kaggle 上真实公开的一份餐饮外卖行为数据集，你要做的是把这份数据从只读磁盘
一路搬到分析看板，并且把每一层的指标算对。

这个差别决定了整门课的重点。上一版里"数据怎么来"是自己写的埋点 SDK 决定的，出了问题
去看 SDK 就行；这一版的数字是**别人给你的、还带着已知瑕疵的**，你要先弄清它长什么样，
再设计怎么装、怎么去重、怎么对账。"数据是脏的"不是意外，是题目的一部分。

| | 上一版 | 这一版 |
|---|---|---|
| 数据来源 | 自造模拟数据（点餐系统埋点） | Kaggle 公开数据集 `jacksonxiu/dining-user-behavior` v1（CC-BY-4.0）|
| 规模 | — | 365 天 / 100 万用户 / **16.92 亿条事件** |
| 实时腿的数据 | 真人在页面上点 | **回放器**把历史事件按时间轴重新"发生"一遍 |
| 查询主线 | 人群包导出 | **快路径（预聚合 毫秒）vs 慢路径（现算 秒级）** 的刻意对比 |

## 数据集

- Kaggle 条目：`jacksonxiu/dining-user-behavior`，版本 v1，许可 **CC-BY-4.0**
- 时间跨度：**365 天**，`2025-11-26` ~ `2026-11-25`，全程 **UTC**
- 落地形态：一份只读的 NFS 卷（PVC `offline-dataset-nfs`，挂载点 `/data`）

实测规模（九张表，全部是真实行数）：

| 表 | 行数 |
|---|---:|
| events | **1,692,021,160** |
| ad_impressions | 1,161,395,367 |
| order_items | 148,523,988 |
| orders | 59,408,526 |
| ad_clicks | 31,918,629 |
| reviews | 16,987,444 |
| users | 1,000,000 |
| menu_items | 418,975 |
| restaurants | 20,945 |

events 是唯一按天分区的表。在磁盘上它是 `events/dt=<date>/part-NN.csv.gz`，
**365 天 × 每天 64 个分片 = 23,360 个文件**，平均每个约 5.7 MB。这个"小文件"是后文
实验4 之所以存在的原因。另一个同样重要的是：64 个分片是**哈希分片，不是时间分片** ——
同一个 `dt=` 目录里的 part-00 和 part-30 时间上是交叉的，这一点在实验2 讲回放器时要用到。

### 数据本身有瑕疵（题目的一部分）

这些坑是**故意留着的**，清洗它们是课程内容，不是数据事故：

- **0.3% 的事件重复上报**：同一个 `event_id` 出现两次。所以 ODS 层**不去重**，去重是 DWD 层的事（实验4 的对账据此设计）。
- **2% 的城市名**用了别名或不同大小写（`北京市` / `Shanghai` / `SHENZHEN`）。
- 8% 的用户没有 `birth_year`，3% 的餐厅没有 `avg_rating`。
- **约 15% 的会话是匿名的**：`user_id` 为空，但 `device_id` 一定在。平台不丢这批行为 ——
  `id-map` stage 按 `device_id` 从同设备的其他会话里补回 `user_id`，补不回来的才保持匿名。
- 退款单的 `actual_amount` 是**负数**（退款金额）。
- 秒级时间粒度 ⇒ 多条事件可能共享同一个时间戳。

### 指标口径（这些口径和数据集的特点强绑定）

数据集里**没有 login 事件**，也没有把购买行为混进事件流。平台的做法不是"绕过"，而是**在 ETL
里把它算出来** —— DWD 层派生两类事件，所以事件分析里 12 类事件齐全：

| 指标 | 口径 |
|---|---|
| 注册 | `users.register_time` 落在统计窗口内 |
| **登录** | DWD 派生的 `login` 事件：每个"当天有会话"的 `(user_id, dt)` 一条（判据 = `session_id` 去重），所以 `uv(login) ≡ DAU` |
| 浏览 | `event_name = 'page_view'` —— **不做 `page_name` 白名单过滤**，`DwdBuildJob.buildFunnel` 第 3 步就是这么写的 |
| 下单 | DWD 派生的 `order` 事件（由 `orders.create_time`）；实时腿回放器也回放同一批订单，`event_id = order:<order_id>` 两腿共用 |
| 支付 | `orders.pay_time` 非空 |

两条必须记住的纪律：

- **UV 不能跨事件相加**：同一个人可能既"登录"又"下单"，把各事件的去重用户数加起来会大于真实用户数。
- **时间口径一律 UTC**。分区是 UTC，而浏览器是 UTC+8，所以前端**采用服务端返回的窗口**，不在客户端自己算"昨天"。

## 两条腿汇到一个 ODS

平台同时跑两条数据腿，它们的产物汇到同一个 ODS 层，再由 DWD 合并——这是整套架构的主干：

```mermaid
flowchart TD
    subgraph PVC["只读 PVC offline-dataset-nfs → /data"]
        P["/data/parquet/&lt;table&gt;<br/>/data/manifest.json"]
    end

    subgraph BATCH["批腿（权威副本，T+1）"]
        P -->|DatasetToOdsJob| ODS["ods.*（ORC，events 按 dt 分区）"]
    end

    subgraph RT["实时腿（当天增量）"]
        R["回放器<br/>读同一份数据集（events + orders），按 event_time 吐 JSON 行"]
        R --> LOG["滚动日志 .log"]
        LOG -->|Flume TAILDIR| K["Kafka track-raw（16 分区）"]
        K -->|TrackEventEtlJob| F["Flink：dim:id_map 归一身份 + 维表盖章"]
        F --> TS["ods.track_stream（Parquet）"]
        F --> MY["MySQL 实时表"]
        F --> RD["Redis 计数"]
    end

    ODS --> DWD["dwd-build → dwd.*<br/>两腿按 event_id 去重合并<br/>身份归一 + 派生 login/order"]
    TS --> DWD
    DWD --> DWS["dws-build → dws.*（用户/餐厅粒度汇总）"]
    DWS --> ADS["ads-build → ads.*（九张分析结果表）"]
    ADS --> MYSQL["ads-to-mysql → MySQL db_course_analytics"]
    MYSQL --> FE["前端 7 个分析页面（毫秒级）"]
    DWS --> THRIFT["Spark Thrift Server 单用户点查（秒级）"]
```

### 查询路径的分工（整套教学叙事的主轴）

| | 与具体用户无关的统计 | 与单个用户相关的查询 |
|---|---|---|
| 例子 | 大盘、事件、漏斗、分布、排行榜、留存曲线 | "看一个用户的所有信息" |
| 怎么算 | Spark 批处理**提前聚合**到 MySQL 的 `ads.*`，前面还有 Redis 缓存 | **Spark Thrift Server（JDBC）** 对 Hive 里的 `dws`/`dwd` **现算** |
| 速度 | **毫秒级** | **秒级**（慢两三个数量级）|

同一套数据、两种口径，**快慢差异是故意的**：预聚合把计算压在离线，换来在线毫秒响应；
单用户点查没法预聚合（用户组合是无限的），只能现场算。整体时效 **T+1**。

## 数据放在哪

三处存储，各管一段：

| 位置 | 内容 | 谁写、谁读 |
|---|---|---|
| PVC `offline-dataset-nfs` → `/data` | `/data/parquet/<table>`（列式原始数据）、`/data/events/dt=<date>/part-NN.csv.gz`、`/data/orders/orders-part-NN.csv.gz`（回放器用）、`/data/manifest.json`（行数/sha256 清单） | 只读。批腿 Spark 读 parquet，回放器读 CSV |
| `s3a://db-course/warehouse/{ods,dwd,dws,ads}` | 数仓四层（Hive 表） | Spark 作业写，Spark/Flink 读写 |
| MySQL `db_course_analytics`（单库） | `ads.*` 的镜像 + 实时看板表 + 维表 | `ads-to-mysql` 写，后端 API 读 |

两个容易踩的点：

- **存储基座是 S3，不是 HDFS**。集群里没有 NameNode/DataNode，所有 warehouse 路径都是 `s3a://`。
- **ODS 是 EXTERNAL 外表**，且 `external.table.purge=false`——`DROP TABLE` 不会删文件。

## 怎么跑作业

整个系统只有**三个**触发入口，别的都从这三个派生：

| 入口 | 触发什么 |
|---|---|
| `helm upgrade` | 建表/建库/建 HBase 命名空间（Helm hook，全部幂等） |
| `scripts/jobs/run-stage.sh` / `run-all.sh` | Spark 批处理**七个 stage** |
| `kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml` | 把 Flink 实时作业提交到常驻 session 集群 |

**批处理不由任何调度器调度**，就是手工脚本——这是刻意的：链路顺序是教学重点，
藏进一个你看不见的 DAG 里反而讲不清。

七个 stage 的**依赖顺序**（后面的读前面的产物，顺序错了不会报"顺序错"，只会读到旧分区）：

```
dataset-to-ods → id-map → dim-to-hbase → dwd-build → dws-build → ads-build → ads-to-mysql
```

`id-map` 把 `device_id` 映射到用户，产物同时落在 Hive（`dwd_id_map`，批腿 DWD 用）和 HBase
（`dim:id_map`，实时腿 Flink 用）。`id-map` 与 `dim-to-hbase` 都要先于 Flink 作业跑。

`run-all.sh` 按这个顺序依次调用 `run-stage.sh`，**失败即停**：

```bash
# 按依赖顺序全跑（默认窗口是 [yesterday, yesterday]，T+1 语义）
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1

# 从中间某一步接着跑
bash scripts/jobs/run-all.sh --from dws-build

# 跑单个 stage
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-30 --dt-to today-1
bash scripts/jobs/run-stage.sh dataset-to-ods --dt-from 2025-11-26 --dt-to 2026-11-25

# 只看会写什么、不真跑
bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run
```

`run-stage.sh` 自己会：把 `--dt-from/--dt-to` 规整成 `yyyy-MM-dd`（`today` / `today-N` /
`yyyyMMdd` 都认）→ 填 `deploy/k8s/spark/spark-stage-job.yaml.tmpl` → `kubectl apply` →
轮询 Job 状态 → 失败时抓日志和事件。前置是把底座 apply 一次：

```bash
kubectl apply -f deploy/k8s/spark/spark-batch-common.yaml
```

## 你要做什么

1. 确认数据集已挂上，并且九张表的行数和 `manifest.json` 对得上（**实验4 的对账**就是拿它做基准）。
2. 把批腿七步跑通一遍，理解每一步的输入输出。
3. 把实时腿（回放器 → Flume → Kafka → Flink）跑起来，看它怎么和批腿在 DWD 汇合。
4. 打开前端 7 个页面，先把"快路径"跑通；再去留存分析页试**单用户点查**（慢路径），亲手感受两个数量级的差距。

## 怎么验证

```bash
# 1) 公用层的 pod 都在
kubectl get pods -n advisor-bbt

# 2) 数据集挂上了、manifest 在
kubectl exec -n advisor-bbt deploy/dataset-replayer -- ls /data
kubectl exec -n advisor-bbt deploy/dataset-replayer -- head -c 400 /data/manifest.json

# 3) 后端在、而且能查到预聚合结果（Service 端口是 8081）
kubectl port-forward -n advisor-bbt svc/analytics-api-svc 8081:8081 &
curl -s http://localhost:8081/api/health
curl -s http://localhost:8081/api/analytics/overview | head -c 400

# 4) 批处理只想看看会提交什么（不真跑）
bash scripts/jobs/run-stage.sh dataset-to-ods --dt-from 2025-11-26 --dt-to 2025-11-27 --dry-run
```

下一步 → [实验2 数据回放与采集](02-data-source.md)。
