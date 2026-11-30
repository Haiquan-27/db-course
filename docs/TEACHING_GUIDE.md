# 教学指南（入门必读）

> **给谁看**：第一次接触大数据项目、会敲几条 Linux 命令、但对 Flink / Spark / Hive 还不熟的同学。
> **怎么用**：先读第 1~3 节建立整体直觉，再按第 5、6 节把平台跑起来；上课按第 8 节的顺序走；
> 数字对不上时直接翻第 9 节。
> **一句话**：这是一个**用公开数据集驱动**的用户行为分析平台，不是自己造数据的模拟系统。

---

## 1. 这个平台教什么

有一份 365 天的点餐行为数据集躺在只读存储上，你要把它从"一堆文件"算成"能在页面上秒开的看板"。
整条链路只有三个要点：

1. **两条腿汇进同一个 ODS。**
   - **批腿（权威副本，T+1）**：数据集 parquet → `DatasetToOdsJob` → `ods.*`（ORC，events 按 `dt` 分区）。
   - **实时腿（当天增量）**：回放器把同一份数据集按事件时间顺序吐成埋点日志 → Flume 采集 → Kafka
     `track-raw` → Flink 消费并做 HBase id-mapping 富化 → `ods.track_stream`（Parquet）+ MySQL 实时表 + Redis 计数。
   两条腿天然重叠，最后在 DWD 层按 `event_id` 去重合并。

2. **数仓分四层：ODS → DWD → DWS → ADS。**
   贴源列名不动（ODS），清洗去重合并（DWD），按用户/餐厅粒度汇总（DWS），
   最后收敛成"前端一条 SQL 就能画图"的宽表（ADS）。

3. **查询分快慢两条路 —— 这是全部教学叙事的主轴。**

   | | 与单个用户无关的统计 | 与单个用户相关的查询 |
   |---|---|---|
   | 例子 | 今天多少人下单、漏斗每步流失多少、上周的大 R 用户是谁 | 看某一个用户这一年干了什么 |
   | 怎么算 | Spark 批处理**提前聚合**到 MySQL 的 `ads.*`（前面还有一层 Redis） | **Spark Thrift Server（JDBC）** 对 Hive 里的 `dws`/`dwd` **现算** |
   | 速度 | **毫秒级** | **秒级**（慢两三个数量级） |

   秒级那条路是**故意**不优化的：100 万个用户各自的明细没法预先各算一份。把这两条路抹平
   （比如给单用户查询也建一套预聚合表）等于把要讲的东西删掉。整体时效是 **T+1**。

---

## 2. 一张图看懂数据流向

```mermaid
flowchart TB
  DS["数据集（只读 PVC /data，parquet）"]

  subgraph Batch["批腿（权威副本，T+1）"]
    D2O["DatasetToOdsJob"] --> ODS["ods.*（ORC，events 按 dt 分区）"]
  end

  subgraph RT["实时腿（当天增量）"]
    RP["回放器（读同一份数据集，按 event_time 吐 JSON 行）"]
    RP --> LOG["日志文件"] --> FL["Flume TAILDIR"] --> KAF["Kafka track-raw（16 分区）"]
    KAF --> FJ["Flink TrackEventEtlJob（+ HBase id-mapping 富化）"]
    FJ --> STR["ods.track_stream（Parquet）"]
    FJ --> RTM["MySQL 实时表"]
    FJ --> RDS["Redis 计数"]
  end

  DS --> D2O
  DS --> RP

  ODS --> DWD["dwd-build → dwd.*（两腿按 event_id 去重合并）"]
  STR --> DWD
  DIM["dim-to-hbase → HBase dim:*"] -.-> FJ
  DWD --> DWS["dws-build → dws.*（用户 / 餐厅粒度汇总）"]
  DWS --> ADS["ads-build → ads.*（九张分析结果表）"]
  ADS --> MY["ads-to-mysql → MySQL db_course_analytics"]
  MY --> FE["7 个分析页面（毫秒级）"]
  MY -.-> API["analytics-api"]
  API --> STS["Spark Thrift Server ← 单用户点查（秒级）"]
  STS -.-> FE
```

记住两条线：

- **批腿**：数据集 parquet → `DatasetToOdsJob` → ODS → DWD → DWS → ADS → MySQL。
- **实时腿**：回放器 → Flume → Kafka → Flink（+ HBase）→ `ods.track_stream`；DWD 再把两条腿合起来。

---

## 3. 数据是什么

数据集是 Kaggle 上的 `jacksonxiu/dining-user-behavior` v1（CC-BY-4.0），**下载来的，不是造的**。
它落在一台只读 NFS PVC（`offline-dataset-nfs`，挂载点 `/data`）上，回放器和 Spark 装载作业
**只读挂载**它，不往对象存储拷副本。

实测规模（这些数字是真的，别按印象改成"几千万用户 / 每天上亿事件"）：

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

- 时间跨度 365 天：`2025-11-26` ~ `2026-11-25`，**全程 UTC**。
- 目录形态：事件在 PVC 上是 `events/dt=<date>/part-NN.csv.gz`，parquet 副本在 `/data/parquet/<table>`。
- `events` 在原始 CSV 形态下有 **23,360 个文件**（平均 5.7 MB）—— "小文件"是整个 ODS 装载作业
  存在的唯一理由，见第 9 节。
- 数据集里**没有 login 事件** —— 这正是课程要讲的"数据缺陷可以算出来"：平台在 DWD 层
  按"该用户当天有会话（`session_id` 去重）"派生出一条 `login` 事件（见第 4 节的
  `IdMapBuildJob` / `DwdBuildJob`），所以事件分析里能直接选到 `login`，而它的 uv 恒等于 DAU。
  **注册** = `users.register_time` 落在窗口内；**登录 = 当天有会话**。

!!! note "为什么要一个回放器"
    数据集是离线文件，而实时链路的重点在"正在发生的事"。回放器把 365 天的历史事件按时间轴
    重新"发生"一遍，Flink 的窗口、Redis 的在线计数、看板的实时曲线才有东西可算。
    它造的**不是假数据** —— 每一行都是数据集里真实存在的事件。

---

## 4. 四层数仓各管什么（含代码位置）

批腿的七个作业都放在 `db-course-spark/src/main/scala/com/db/course/spark/`：

| 层 / 作业 | 类 | 干什么 | 关键代码 |
|---|---|---|---|
| ODS 装载 | `DatasetToOdsJob` | 数据集 parquet → `ods.*`（ORC）；**重写小文件**；与 manifest 逐表对账 | `DatasetToOdsJob.scala` |
| 设备→用户映射 | `IdMapBuildJob` | `ods.events ∪ ods.orders` 里 `user_id` 非空的行 → `dwd.dwd_id_map`（Hive）+ HBase `dim:id_map`；每台设备取窗口内**最近一次**登录，匿名会话据此补回 `user_id` | `IdMapBuildJob.scala` |
| 维表入 HBase | `DimToHBaseJob` | `ods.users/restaurants/menu_items` → HBase `dim:user/restaurant/item`（Flink 的维表盖章用） | `DimToHBaseJob.scala` |
| DWD 明细层 | `DwdBuildJob` | 两腿按 `event_id` 去重合并（批腿赢）；**身份归一**（id_map 补 `user_id`）；**派生 `login` / `order` 事件**；维表衍生列；漏斗事实 | `DwdBuildJob.scala` |
| DWS 汇总层 | `DwsBuildJob` | `dws_user_daily` / `dws_user_profile` / `dws_user_retention` / `dws_restaurant_daily` | `DwsBuildJob.scala` |
| ADS 应用层 | `AdsBuildJob` | 九张分析结果表（总览 / 事件 / 漏斗 / 分布 / 榜单 / 留存 / 热力 / 维度元数据 / 榜单元数据） | `AdsBuildJob.scala` |
| ADS → MySQL | `AdsToMySQLJob` | 按列名把 `ads.*` 搬进 MySQL `db_course_analytics`（前端毫秒查的那一层） | `AdsToMySQLJob.scala` |

实时腿在 `db-course-flink/src/main/java/com/db/course/flink/`，入口是 `TrackEventEtlJob`；
富化逻辑在 `DimEnrichmentFunction`（先按 `dim:id_map` 归一身份，再用有效 id 查 `dim:user` 盖章），
三个出口分别在 `RedisCounterSink`、`MysqlStatsSink` 与 Parquet 落库路径里。

后端 API 在 `db-course-analytics/`（Spring Boot 3 / JDK 17），前端在
`db-course-analytics-frontend/`（Vue 3）。

---

## 5. 把平台跑起来（部署）

集群部署由**一个 Helm chart** 驱动：`deploy/helm/db-course/`。它分两层 profile，**两个一起才是一套完整环境**：

- `profiles/infra.yaml` —— 启用中间件层：`infra.kafka` / `infra.hbase` / `infra.zookeeper`。
- `profiles/app.yaml` —— 启用应用层：`app.mysql` / `app.redis` / `app.hiveMetastore` /
  `app.analyticsApi` / `app.analyticsFrontend`。

```bash
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt \
  -f deploy/helm/db-course/profiles/infra.yaml \
  -f deploy/helm/db-course/profiles/app.yaml
```

**建表是 hook 干的，不是脚本。** `helm upgrade` 每次都会跑四个幂等 init Job（全部是
`CREATE … IF NOT EXISTS`，重跑无害）：

| Job | 建什么 |
|---|---|
| `db-course-storage-init` | 在 S3 上建好 `warehouse` / `jars` / `flink-checkpoint` 三个前缀，并顺手验证 S3 端点与凭据 |
| `db-course-hive-init` | Hive `ods/dwd/dws/ads` 四库 + 各层表（执行 `config/hive-ddl.sql`） |
| `db-course-hbase-init` | HBase 命名空间 `dim` + 四张表：`dim:user` / `dim:restaurant` / `dim:item` / `dim:id_map` |
| `db-course-mysql-init` | MySQL 库 `db_course_analytics` + ADS 表（`deploy/helm/db-course/files/schema/analytics.sql`） |

**两个常驻组件默认是关的**，只在讲对应那一节时才打开（改 `profiles/app.yaml` 里的开关再 upgrade）：

- `app.replayer`（回放器，实时腿的数据源）—— 讲"实时腿"那一节（实验 2、3）才开。
- `app.sparkThrift`（Spark Thrift Server，单用户点查）—— 讲"点查 vs 预聚合"那一节（实验 8）才开；
  它要为一个查询常驻一个 Spark 驱动，内存占用不小。

`values.yaml` 里能调的关键项：`storage.dataset.claim`（数据集 PVC 名）、`storage.s3.*`（对象存储端点与桶）、
`app.replayer.speed` / `dtFrom` / `dtTo`（回放节奏与日期窗口）、`ingress.*`（对外域名）。

> 单实例部署：库名 / 表名 / topic 都是固定名（见 `_helpers.tpl`），没有按学号隔离的命名层。

---

## 6. 跑批：七个 stage 的顺序与依赖

批处理**不走调度器**，走两个手工脚本：

- `scripts/jobs/run-all.sh` —— 按依赖顺序把七个 stage 全跑一遍。
- `scripts/jobs/run-stage.sh` —— 只跑一个 stage。

```bash
# 先 apply 一次共享前置（ServiceAccount/RBAC、executor pod 模板、S3A 配置、driver 包装脚本）
kubectl apply -f deploy/k8s/spark/spark-batch-common.yaml

# 按依赖顺序全跑（默认窗口是「昨天」这一天；这里显式给 30 天）
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1

# 只跑一层 / 只看看它会写什么 / 提交就走
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-7 --dt-to today-1
bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run
bash scripts/jobs/run-stage.sh dws-build --no-wait
```

日期写法三种都认：`today` / `today-N` / `yyyy-MM-dd`。**默认窗口是 `[昨天, 昨天]`**，因为整条链路
的目标时效是 T+1 —— "跑今天的作业"默认指"处理昨天这一天的数据"。

七个 stage 的顺序与依赖（`run-all.sh` 顶部 `ALL_STAGES`）：

```
dataset-to-ods   数据集 parquet → ods.*（读 PVC）
id-map           ods.events ∪ ods.orders → dwd.dwd_id_map + HBase dim:id_map（设备→用户）
dim-to-hbase     ods 维表 → HBase dim:*（Flink 实时腿的维表盖章用）
dwd-build        ods → dwd.*（身份归一、去重、派生 login/order、维表衍生列、漏斗步）
dws-build        dwd → dws.*（用户 / 餐厅粒度汇总）
ads-build        dws + dwd → ads.*（九张分析结果表）
ads-to-mysql     ads.* → MySQL（前端毫秒查的那一层）
```

- `id-map` 与 `dim-to-hbase` 都必须在 Flink 作业之前 —— 前者给实时腿补 `user_id`，
  后者给实时腿盖维表列；少了任何一个，Flink 作业照样 RUNNING，只是补出来的列全是空。
- `dwd-build` 读 `dwd_id_map` 做身份归一，所以 `id-map` 是它的硬前置；之后全部串行依赖。

!!! danger "顺序错了不会报错，只会读到旧分区"
    后面的 stage 读前面写的表。顺序错了不会报"顺序错"，只会报表不存在，或者**更糟** ——
    读到上一次运行留下的旧分区。后者不报错，只是数字不对，而数字不对是这个系统里
    **最难被发现**的一类故障。间隔一天以上重跑某层，要**从它往上把受影响的 `dt` 一起重跑**：
    只补 DWS 而不补 DWD，DWS 会拿旧分区算出新结果，且没有任何报错。

`run-all.sh` 是**失败即停**的：某个 stage 挂了就停在原地，不带半截数据往下走 —— 下游全部依赖上游，
继续跑只会把错误数据往下传播，而每个 stage 动辄半小时，早停早发现。

---

## 7. 规模与耗时预期

规模用第 3 节的表。耗时只给**量级**，因为同一份数据在不同资源配额下差很多：

- `dataset-to-ods` 是全量装载 + 小文件重写，**最重的一步之一**（作业脚本里给的 deadline 是 12 小时，
  理由见 `run-stage.sh` 的注释：写几万个文件的 commit 在 NFS 后端的 S3 网关上慢一个量级）。
- `id-map` 要对窗口内的 events + orders 做一次按 `device_id` 的 shuffle（8 个 executor）；
  它只搬 id、结果很小，但读的量最大。整年窗口跑一次，日常按 d7 增量。
- `dwd-build` 是**全链最重的一步** —— 17 亿行事件去重（脚本给它 12 个 executor，deadline 6 小时）。
- `dws-build`、`ads-build` 是聚合，读上游全量、写的结果很小，轻得多。
- `dim-to-hbase`、`ads-to-mysql` 只搬维表 / 只搬统计量，分钟级到小时级。

每个 stage 具体的 deadline、executor 数量与内存，都写在 `scripts/jobs/run-stage.sh` 顶部的
`case "$STAGE"` 里 —— 想知道"某个作业吃什么参数、给多少资源"，看那一处就够。

---

## 8. 讲课顺序建议

按 `docs/tutorial/` 下的实验 01~08 排，**顺序 = 数据流顺序**，每个实验对应一层。下表是每个实验
落到的代码文件（供你带着读源码）：

| # | 实验 | 讲什么 | 对应代码 |
|---|---|---|---|
| 1 | 全貌与数据集 | 链路全景、数据在哪、作业怎么跑 | Helm hook（建表）+ `config/hive-ddl.sql` |
| 2 | 数据回放与采集 | 回放器 → Flume → Kafka `track-raw` | `scripts/dataset-replayer/src/*.js`、`config/flume-track.conf`、`config/kafka-setup.sh` |
| 3 | Flink 实时消费与 id-mapping | 消费 + 身份归一（`dim:id_map`）+ HBase 富化 + 三个出口 | `db-course-flink/.../TrackEventEtlJob.java`、`DimEnrichmentFunction.java`、`deploy/k8s/flink/flink-track-etl.yaml`、`IdMapBuildJob.scala`、`DimToHBaseJob.scala` |
| 4 | ODS 装载 | 小文件重写、dt 分区、与 manifest 对账 | `DatasetToOdsJob.scala` |
| 5 | DWD 明细层 | 两腿去重合并、身份归一、派生 `login`/`order`、维表衍生列、漏斗步 | `DwdBuildJob.scala` |
| 6 | DWS 汇总层 | 用户日汇总、画像、留存矩阵 | `DwsBuildJob.scala` |
| 7 | ADS 与五类分析指标 | 九张结果表的指标口径 | `AdsBuildJob.scala`、`AdsToMySQLJob.scala` |
| 8 | 点查与查询服务 | Spark Thrift Server、快慢路径对比、SQL 护栏 | `SparkQueryService.java`、`AdsQueryService.java`、`AnalyticsCacheService.java`、`RetentionController.java`、`db-course-analytics-frontend/src/views/analytics/*.vue` |

前端一共 **7 个页面**（hash 路由）：`/overview` 总览、`/events` 事件分析、`/funnel` 漏斗分析、
`/distribution` 分布分析、`/leaderboard` 排行榜、`/retention` 留存分析（含单用户点查 + 只读 SQL 控制台）、
`/heatmap` 点击热力。侧栏顺序就是这套讲解顺序 —— 先看整体，再逐类分析，最后是明显更慢的单用户点查。

后端端点统一前缀 `/api/analytics`（另有 `/api/health`）。

!!! warning "SQL 护栏在服务端，前端校验挡不住 curl"
    第 8 个实验里的"只读 SQL 控制台"能自己写查询验证前面的数字，但护栏是**服务端强制**的
    （见 `SparkQueryService.guard`）：只允许单条 `SELECT`（不接受 `WITH`、分号、注释），
    每个 `FROM`/`JOIN` 的表都必须是 `dws.` / `ads.` / `dwd.` 前缀，没写 `LIMIT` 会补上，
    写操作一律拒绝。这些约束写在前端会被 curl 绕过，所以必须落在服务端。

---

## 9. 卡住了怎么办：常见故障与排查

| 症状 | 根因 | 怎么确认 |
|---|---|---|
| 每次查询都开几万个 task，后端被压死 | 数据集 events 是两万多个 5.7 MB 的小文件，直接当数仓表用 | 看 `ods.events` 目录下的文件数；正常应是每个 `dt` 一个 ~256 MB 的大文件。`DatasetToOdsJob` 存在的唯一理由就是重写小文件 |
| 实时腿的富化列（`user_city` / `restaurant_cuisine` 等）**全是 null**，但不报错 | Flink 作业查不到 HBase `dim:*` 表，每条事件都走了空查 | 先确认 `dim-to-hbase` 跑过、`dim:user` 等表存在。**顺序关键**：必须先 `id-map` + `dim-to-hbase`，再提交 Flink 作业 |
| `user_id_mapped` 全空 / `identity_mapped` 一直为 0 | `dim:id_map` 没建好（`id-map` 没跑，或窗口没覆盖这批设备） | 先 `run-stage.sh id-map`，再重放实时腿 |
| 所有带时间的指标整体差 8 小时 | 数据集全程 **UTC**，而浏览器 / 容器默认 UTC+8 | 分区 `dt` 是 UTC 日期；前端**采用服务端返回的窗口**，不在客户端算"昨天"。Spark 会话固定 `spark.sql.session.timeZone=UTC` |
| 表能建、作业能起，第一次查询才报 `No FileSystem for scheme s3a` | Spark 发行包不带 `hadoop-aws` / `aws-sdk`（Hive 镜像带，Spark 镜像不带） | 批处理靠 initContainer 把 jar 注入 `/s3jars`；Spark Thrift 靠 initContainer 拉进 `/opt/sparkjars`。见 `spark-batch-common.yaml` 与 `spark-thrift.yaml` 的注释 |
| 用 `spark.hive.*` 配端口"改了没反应"，也不报错 | `spark.hadoop.<key>` 才会被原样塞进 HiveConf；`spark.hive.*` 在 Spark 3.5 里没有对应转发 | 改 `spark.hadoop.hive.server2.thrift.port`。写错时因为默认值恰好就是 10000，不会当场暴露 |
| Grafana 上 Spark 的面板一片空白 | Prometheus 抓的是 Spark UI 的 **4040 端口 `/metrics/prometheus`**，不是 Thrift 的 10000 | 10000 是二进制 Thrift 协议，对它发 HTTP GET 抓不到。检查 pod 上的抓取注解指向 4040 |
| 大目录 `overwrite` 卡住 / 写 S3 极慢 | 默认 committer 逐文件 rename 在 NFS 后端上等于 copy+delete；批量删除会挂在 multi-object delete 上 | 用 magic committer（实测 245s → 45s），并关 `fs.s3a.multiobjectdelete.enable`。批处理模板已配好 |
| ODS 装载后对账"行数对不上" | 数据集本身约 **0.3%** 的事件是重复上报的（同一 `event_id` 出现两次） | **ODS 层行数必须等于 manifest 的 `tables.<t>.rows`**。去重是 DWD 层的事 —— 在 ODS 去重会让对账永远对不上 |
| api 容器 `CrashLoopBackOff`，报错完全看不出根因 | `hive-jdbc` 用了普通版本，拖进整个 HiveServer2 服务端栈，`apache-jsp` 注册的 `org.apache.juli.logging.Log` provider 让 Tomcat 起不来 | `hive-jdbc` 必须用 **`standalone` classifier**。CI 构建里已改成 standalone（见最近的提交） |
| Spark Thrift 慢到不像"点查" | 用了 k8s 集群模式：每个会话都要起 executor pod，每个 pod 还要重拉 410 MB 的 Spark 发行包（约 66 秒/pod） | Thrift Server 用 `local[2]` 而不是集群模式（见 `spark-thrift.yaml` 注释） |
| 单用户点查返回 503 | Spark Thrift Server 没开（`analytics.spark.jdbc-url` 为空是默认状态） | 快路径接口照常工作，只有点查不可用。要到实验 8 才开 `app.sparkThrift` |
| 数字本身不对（不是接口报错） | 顺序错，读到了上一次的旧分区；或聚合口径用错 | 见第 6 节"顺序错了不报错"。另外：**漏斗用户数必须单调不增**（拿它当断言）、分布的区间占比之和 ≈ 1、排行榜的 `rank_delta = prev_rank - rank`（空值 = **新上榜**，不是下降）、**UV 不能跨事件相加**（同一个人可能既登录又下单） |

!!! note "Kubernetes 上的 pod 建不出来"
    Spark 批处理的 driver / executor 的 `requests`/`limits` 要受 namespace 的 LimitRange 约束
    （memory 比值 ≤ 4）。比值超了 pod 根本创建不出来，而 Job 上只会显示 `FailedCreate`。
    改 executor 的核数 / 内存时，要对得上 pod 模板里的 limits（见 `run-stage.sh` 顶部注释）。

---

## 10. 代码放在哪里

```
db-course-common/              公共 DTO / 实体 / 工具
db-course-analytics/           分析后端 API（Spring Boot 3 / JDK 17）
db-course-analytics-frontend/  分析前端（Vue 3 / Vite，7 个页面）
db-course-spark/               Spark 批作业（Scala，JDK 8）：上表七个作业
db-course-flink/               Flink 实时 ETL 作业（Java，JDK 8）
scripts/dataset-replayer/      数据集回放器（Node.js）
scripts/jobs/                  批处理触发脚本（run-all.sh / run-stage.sh）
config/                        本地 docker-compose + Hive DDL + Flume / Kafka 配置
deploy/helm/db-course/         Helm chart（集群部署）
deploy/k8s/                    Flink 提交 Job、Spark 批处理底座、数据集 PVC 等
docs/                          本文档站（`docs/superpowers/` 是历史设计归档，别当当前实现）
```

想改前端页面，看 `db-course-analytics-frontend/src/views/analytics/`；想改某层的算法，
看 `db-course-spark/src/main/scala/com/db/course/spark/` 下对应的 `*Job.scala`；
想知道"某个 stage 吃什么参数"，看 `scripts/jobs/run-stage.sh` 的 `case "$STAGE"`。

下一步：从 [实验 1 · 全貌与数据集](tutorial/01-overview.md) 开始。
