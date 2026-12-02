# 数据流全景

这一页讲整套系统**怎么搭、数据怎么流、每个决定为什么这么定**。部署与作业提交细节见
[部署手册](../deployment/handbook.md)。

## 全景图

```mermaid
flowchart TB
    DS["数据集（只读 PVC offline-dataset-nfs，挂 /data）<br/>365 天 · 16.9 亿条事件 · parquet + csv.gz"]

    subgraph batch["批腿 —— 权威副本，T+1"]
        direction TB
        ODS["ods.*&nbsp;&nbsp;ORC<br/>events 按 dt 分区"]
        DWD["dwd.*&nbsp;&nbsp;明细<br/>两腿按 event_id + device_id 去重合并"]
        DWS["dws.*&nbsp;&nbsp;用户/餐厅粒度汇总"]
        ADS["ads.*&nbsp;&nbsp;九张分析结果表"]
        ODS --> DWD --> DWS --> ADS
    end

    subgraph rt["实时腿 —— 当天增量"]
        direction TB
        RP["回放器<br/>按 event_time 顺序吐 JSON 行"]
        FL["Flume TAILDIR"]
        KF["Kafka<br/>track-raw (16 分区)"]
        FK["Flink TrackEventEtlJob<br/>+ HBase id-mapping 富化"]
        TS["ods.track_stream<br/>Parquet"]
        RTM["MySQL 实时表<br/>Redis 计数"]
        RP --> FL --> KF --> FK
        FK --> TS
        FK --> RTM
    end

    HB[("HBase dim:user<br/>dim:restaurant<br/>dim:item<br/>dim:id_map")]

    DS -->|DatasetToOdsJob| ODS
    DS -->|读同一份数据| RP
    HB -.->|富化查维表| FK
    DS -->|DimToHBaseJob| HB

    MY[("MySQL db_course_analytics<br/>ADS + 实时表 + 维表")]
    ADS -->|AdsToMySQLJob| MY
    RTM --> MY

    API["analytics-api<br/>:8081"]
    MY -->|预聚合| API
    STS["Spark Thrift Server<br/>:10000"]
    DWS -.->|现算| STS
    STS -->|JDBC| API

    FE["analytics-frontend<br/>7 个分析页面"]
    API --> FE
```

两条腿的汇合点是 **DWD**：批腿是权威副本，实时腿补当天的增量，两边按 `(event_id, device_id)`
去重合并，`_prio` 更小的批腿优先。**键里必须带 `device_id`**：数据集的 `event_id` 并不唯一
（约 0.3% 的事件重复上报，其中少数是两台设备共用了同一个 `event_id`），只按 `event_id` 去重会把
其中一个人的事件判给另一个人。排序键还必须是全序（`_prio, event_time, session_id, user_id`），
否则平局由 shuffle 决定 —— 这个视图被 `login` 派生和 `INSERT OVERWRITE` 各读一次，两次读会选出
不同的赢家，`uv(login) ≡ DAU` 这条断言就会随机破掉。
这个结构是工业界的常规做法 —— 离线链路保证"历史数据一定准"，实时链路保证"今天的数据现在就有"。

## 数据集

来自 Kaggle 的 [`jacksonxiu/dining-user-behavior`](https://www.kaggle.com/datasets/jacksonxiu/dining-user-behavior) v1
（CC-BY-4.0），已经下载到集群的一块只读 NFS 卷上（PVC `offline-dataset-nfs`，200Gi RWX，
挂载点 `/data`）。

| 表 | 行数 | 说明 |
|---|---:|---|
| events | 1,692,021,160 | 行为事件，按 `event_date` 分区 |
| ad_impressions | 1,161,395,367 | 广告曝光 |
| order_items | 148,523,988 | 订单明细 |
| orders | 59,408,526 | 订单 |
| ad_clicks | 31,918,629 | 广告点击（带 `click_x`/`click_y`/视口尺寸） |
| reviews | 16,987,444 | 评价 |
| users | 1,000,000 | 用户维表 |
| menu_items | 418,975 | 菜品维表 |
| restaurants | 20,945 | 餐厅维表 |

- **时间跨度**：365 天，`2025-11-26` ~ `2026-11-25`，全程 **UTC**
- **落点**：`/data/parquet/<table>`（Spark 读）、`/data/manifest.json`（对账用）、
  `/data/{README,DATA_DICTIONARY,COLUMN_MAPPING}.md`（数据字典，已抄进 [数据集说明](../dataset/README.md)）
- **事件在 PVC 上是 `events/dt=<date>/part-NN.csv.gz`** —— 回放器读的就是这份 CSV
- **订单在 PVC 上是 `orders/orders-part-NN.csv.gz`**（64 个分片，**不按日期分区**）——
  回放器按 `create_time` 过滤当天的订单，派生出 `order` 事件

数据集里**没有 `login` 事件**，也没有把购买混进事件流。平台不绕过这两个缺陷，而是在 ETL 里
把它们算出来（`id-map` + DWD 派生），所以事件分析里是 12 类事件。口径必须在文档里说死，
否则各层算出来的数字对不上：

| 口径 | 定义 |
|---|---|
| 注册 | 漏斗首步的 cohort 是**截至窗口末日已注册的全部用户**（`dwd_user.register_dt <= dt`），不是"窗口内新注册"。这份数据集的 `register_time` 只到 2026-09-13，按"窗口内"取会让任何以 10~11 月结束的窗口首项为 0、五步全被乘成 0；"窗口内新注册人数"单独看 `ads_overview_daily.new_users` |
| **登录** | DWD 派生的 `login` 事件：每个"当天有会话"的 `(user_id, dt)` 一条（判据 = `session_id` 去重），`uv ≡ DAU` |
| 浏览 | `event_name = 'page_view'`（不做 `page_name` 白名单过滤 —— `DwdBuildJob.buildFunnel` 就是这么写的） |
| 下单 | DWD 派生的 `order` 事件（由 `orders.create_time`；实时腿回放同一批订单，`event_id = order:<order_id>`） |
| 支付 | `orders.pay_time` 非空 |

> **为什么列名直接用数据集的公开列名**（`event_name` / `properties` / `item_id` / `page_name`），
> 而不是换成内部那套（`event_type` / `extra_data` / `dish_id`）：贴源层的价值就在于"能和原始数据
> 逐列对上"。中间加一层改名，每次对数都要在脑子里做一次翻译，出了问题也说不清是采集错了还是
> 改名错了。改名只发生在一处 —— 回放器（它把 `event_name` 写成 Flink 认得的事件类型）。

## 存储基座

**数仓在一块 NFS 共享盘上。** 它是 PVC `warehouse-nfs`，每个要碰数仓的 pod 都把它挂在
**同一个绝对路径** `/warehouse` 上，于是表的 LOCATION 就是一个本机路径：

```
file:///warehouse/{ods,dwd,dws,ads}              ← Hive 外表 + Spark 作业的产出
file:///warehouse/hive-warehouse                 ← Hive Metastore 的库目录
s3a://db-course/{spark,jars,flink-checkpoint}    ← 产物分发：Spark 发行包、作业 jar、Flink 检查点
```

**"同一个路径"不是风格问题，是硬约束。** 表 LOCATION 就是一个字符串，写在里面的路径，
读写它的进程必须能在那个路径上看到数据。`file:///...` 没有网关可以兜底：卷没挂上**不会报错**，
只会看到空目录 —— Spark Thrift Server 漏挂那一次的表现就是"表都在、查询也返回，只是每张表都是空的"。
所以 `values.yaml` 的 `storage` 一节把这条写在最前面。

**写入权限**：这块盘上会有三种身份建目录 —— hive 镜像 uid 1000、spark 镜像（entrypoint
`gosu` 之后 uid 185）、Flink（root）；NFS 不做 uid 映射。规则只有一条：**每个写数仓的进程
都设 `fs.permissions.umask-mode=000`**（Hadoop 的 LocalFileSystem 认这个键，新建目录即 777），
建库建表那一侧再补一次 `chmod 0777`。

对象存储没有退役，但它只承担**产物分发**：网关是集群内的 `http://s3.bbt.sspu.edu.cn`
（只有 80 端口，所以 `fs.s3a.connection.ssl.enabled=false`；非 AWS 网关必须开
`fs.s3a.path.style.access`）。凭据在 Secret `db-course-secrets`，容器启动时用 `sed` 把
`core-site.xml` 里的 `__S3_ACCESS_KEY__` / `__S3_SECRET_KEY__` 换掉 ——
这是 chart 里统一的凭据注入模式（"ConfigMap 带占位符 + 容器启动 sed"）。

**为什么 HBase 是例外**：BulkLoad 要往 RegionServer 的本机路径写 HFile（对象存储没有
rename / append 语义），所以它跑成单进程 + 本地 PVC 盘。

**为什么数据集不拷一份进数仓盘**：数据集在同一个 namespace 的另一块只读 PVC 上
（`offline-dataset-nfs` → `/data`），Spark 作业与回放器都直接只读挂载它。
拷一份 71 GB 的副本只会多出一个需要同步的副本 —— 没有任何一步需要它。

## 批腿：ODS → DWD → DWS → ADS

入口是 `scripts/jobs/run-all.sh`，七个 stage **按依赖顺序**跑：

| stage | 作业类 | 读 | 写 |
|---|---|---|---|
| `dataset-to-ods` | `DatasetToOdsJob` | `/data/parquet/*` | `ods.*`（ORC） |
| `id-map` | `IdMapBuildJob` | `ods.events` + `ods.orders`（`user_id` 非空的行） | `dwd.dwd_id_map`（Hive）+ HBase `dim:id_map` |
| `dim-to-hbase` | `DimToHBaseJob` | `ods.users/restaurants/menu_items` | HBase `dim:*` |
| `dwd-build` | `DwdBuildJob` | `ods.*` | `dwd.*` |
| `dws-build` | `DwsBuildJob` | `dwd.*` | `dws.*` |
| `ads-build` | `AdsBuildJob` | `dws.*` + `dwd.*` | `ads.*` |
| `ads-to-mysql` | `AdsToMySQLJob` | `ads.*` | MySQL `db_course_analytics` |

```bash
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1
bash scripts/jobs/run-stage.sh dws-build --dt-from today-7 --dt-to today-1   # 单跑一层
bash scripts/jobs/run-all.sh --from dws-build --dt-from today-7   # 从中间某一步接着跑
bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run             # 只看会写什么
```

**顺序错了不会报"顺序错"**，只会读到上一次运行留下的旧分区 —— 不报错，只是数字不对。
数字不对是这类系统里最难发现的一类故障，所以 `run-all.sh` 把顺序写死在脚本里，
并且**失败即停**（某个 stage 挂了就停在原地，不带着半截数据往下走）。

### ODS 装载为什么单独是一个作业

`DatasetToOdsJob` 存在的唯一理由是**小文件**：它读的是 `parquet/` 这份副本，九张表合计
**8,629 个** parquet 文件（`events` 一天约 23 个，365 天下来约 8,395 个）。直接拿它当数仓表用，
每次查询要开几千上万个 task，光调度开销就压死后端。这个作业把源数据重写成 ~256 MB 的大文件
（文件数下降**两个数量级**），下游每一层都受益。

> 别把这份 parquet 的文件数和 `events/dt=*/part-NN.csv.gz` 那份 CSV 的 **23,360 个**搞混 ——
> 那是回放器读的副本（一天 64 个哈希分片），两个数字属于两份不同的副本。

三件事必须一起做对，缺一个就会慢到跑不完：

1. **输出文件数按源数据字节数算**，不是拍脑袋定的
2. **events 按 `dt` 重分区** ⇒ 每个 dt 恰好 1 个文件（而不是"一天一个 task 各写一份"）
3. **提交器用默认的**：数仓在本机路径上，`_temporary` 就落在表目录里，job 提交时 rename 到表根 ——
   POSIX 上这一步就是改名，不需要 S3A 时代的 magic / directory committer
   （为它们注入 `/s3jars` 那一套已经随数仓搬离对象存储一起删掉了）

**对账**：装完逐表 `count(*)` 必须等于 `manifest.json` 里 `tables.<t>.rows`，九张表都要过。
注意数据集本身有 ~0.3% 的事件是**重复上报**的（同一 `event_id` 出现两次），其中一小撮
（实测 ~362 起/天）是**两台设备共用了同一个 `event_id`** —— `user_id`/`device_id` 都不同、
`event_time` 还相同。所以
**行数相等才是对的** —— 去重是 DWD 层的职责（键 = `event_id` + `device_id`），ODS 层去重会让
对账永远对不上。

## 实时腿：回放器 → Flume → Kafka → Flink

```mermaid
flowchart LR
    PV["PVC /data<br/>events/dt=*/part-*.csv.gz"] --> RP["回放器<br/>dataset-replayer"]
    RP -->|"tmp + rename<br/>滚动日志"| LOG["日志文件<br/>(emptyDir)"]
    LOG -->|"TAILDIR"| FL["Flume sidecar"]
    FL -->|produce| KF["Kafka track-raw"]
    KF -->|consume| FK["Flink TrackEventEtlJob"]
    HB[("HBase dim:*")] -.->|"异步 Get"| FK
    FK -->|"Parquet<br/>按 dt 分区"| OTS["ods.track_stream"]
    FK -->|"窗口聚合"| MY["MySQL 实时表"]
    FK -->|"HLL 计数"| RD["Redis"]
```

**回放器**（`scripts/dataset-replayer/`，Node.js）读的是 **CSV.gz 而不是 Parquet** ——
数据集里 `events/dt=*/part-NN.csv.gz` 原样在，用 `zlib` + 手写 CSV 解析就够了，不引重依赖。
它按 `event_time` 升序吐出行 JSON，产物用 `tmp + rename` 追加到滚动日志，
再由**同 Pod 里的 Flume sidecar** 用 TAILDIR 采集进 Kafka。

> **为什么是 sidecar 而不是独立的采集服务**：回放器和采集器之间传的是"一个正在写的文件"，
> 拆成两个部署就要多一层共享卷和一堆生命周期协调。放同一个 Pod 里，日志目录就是 `emptyDir`，
> 谁都不用操心。

**Flink 作业**（`db-course-flink/.../TrackEventEtlJob.java`）做两件事：

1. **HBase id-mapping 富化** —— 用 `user_id` 取用户属性（城市/性别/价格档/注册渠道）、
   用 `restaurant_id` 取餐厅属性（菜系），**盖章到每条事件上**。
   这就是"用户属性和用户行为的 id-mapping"：原始事件里只有 `user_id`，
   富化之后每条事件才自带"这个用户是哪个城市的"。
2. **六个出口分流** —— 富化后的 JSON 写回 Kafka `track-clean`；Parquet 写 `ods.track_stream`
   （实时 ODS）；窗口聚合写 MySQL 实时表（`t_rt_event_stats_daily` / `t_rt_event_stats_hourly`）；
   按分钟去重写 `t_rt_online_devices`（分钟级在线设备数，窗口内精确去重）；
   HyperLogLog 计数写 Redis（小时级在线量）。

> **这个作业依赖 `id-map` 与 `dim-to-hbase` 都已经跑过。** 少了 `dim:id_map`，匿名事件的
> `user_id` 永远补不回来（`user_id_mapped` 恒为 null，累加器一直停在 0）；少了维表，
> 富化查不到**不报错**，只是所有富化列都是 `null` —— 作业照样 RUNNING、数据照样在流。
> 这是最难查的一类故障，所以排查清单里专门有一条。

> **MySQL 那两个 sink 是 best-effort + 定时 flush。** 窗口是**处理时间** 5 分钟（不这么做
> 水位线会被空闲分区冻住，见 `TrackEventEtlJob` 的注释），而两站表是
> `ON DUPLICATE KEY UPDATE cnt = cnt + VALUES(cnt)` 的**累加**语义 —— 重放窗口会偏多、
> flush 失败会丢这一批，准数只认批处理那侧的 `ads_*`。落库节奏既看批大小（100 行）
> 也看时间（每 30 秒），因为统计窗口的 key 只有 `dt × event_name`（回放固定一天时
> 一个窗口只产出十几行），只按批大小攒要 40 分钟才可见 —— 看板上表现为"实时面板
> 冻住"，而链路其实是通的。

提交方式是把它交给常驻的 session 集群：

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
```

## 服务层：查询怎么走

与具体用户**无关**的统计（今天多少人下单、漏斗每步流失、上周的大 R 用户）由 Spark
批处理提前聚合成 `ads.*` 写进 MySQL，前端查表，前面还有一层 Redis 缓存。

与**单个用户**相关的查询（"这个用户这一年干了什么"）没法预先对 100 万个用户各算一份，
交给 Spark Thrift Server 对 `dws`/`dwd` 现算。

接口全部挂在 `/api/analytics` 下（另有 `/api/health`）：

| 端点 | 数据来源 |
|---|---|
| `GET /overview`、`/overview/home`、`/overview/online` | `ads_overview_daily` + 实时表 |
| `GET /events/daily`、`/events/names` | `ads_event_daily` |
| `GET /funnel`、`/funnel/windows` | `ads_funnel_daily` |
| `GET /distribution`、`/dimensions`、`/windows` | `ads_distribution` |
| `GET /leaderboard`、`/boards` | `ads_leaderboard` |
| `GET /retention/cohort`、`/days` | `ads_retention_cohort` |
| `GET /retention/user/{userId}` | **Spark Thrift Server 现算** |
| `POST /retention/query` | **Spark Thrift Server 现算**（只读 SQL 控制台；由 `RetentionController` 提供，所以挂在 `/retention` 下） |
| `GET /heatmap`、`/placements` | `ads_click_grid` |
| `GET /meta` | 各选择器的候选项 + Spark/缓存可用性 |

### Spark Thrift Server

现算点查的载体是常驻的 `spark-thrift` Deployment（`apache/spark:3.5.0` + hive-site 指向同一个
metastore），对外 `spark-thrift-svc:10000`，`analytics-api` 通过 `SPARK_JDBC_URL`
（ConfigMap `db-course-config` 的 `spark-thrift-jdbc`）用 HikariCP 连它。

三个实现取舍：

- **用 `local[2]` 而不是 k8s 集群模式**：省掉每个会话都拉一遍 410 MB 的 Spark 发行包
  （每个 executor pod 约 66s），也避开了"driver 广播裸 pod 名"的 DNS 陷阱。
- **Prometheus 抓的是 4040 的 `/metrics/prometheus`，不是 Thrift 端口 10000** ——
  10000 说的是二进制 Thrift 协议，HTTP GET 抓不到，只会让面板空着而没人怀疑注解写错了。
- **`spark.hadoop.*` 与 `spark.hive.*` 不等价**：`spark.hadoop.<key>` 会被原样放进 HiveConf；
  `spark.hive.*` 在 Spark 3.5 里没有对应的转发 —— 而且错了看不出来，因为
  `hive.server2.thrift.port` 默认就是 10000。

### SQL 控制台的护栏在服务端

留存页上那个只读 SQL 控制台，护栏**不是**前端校验（前端校验挡不住 `curl`）：

- 只允许 `SELECT`
- 库名必须写成 `库.表` 形式，且限定在 `dws` / `dwd` / `ads`
- 没写 `LIMIT` 会被服务端补上
- 写操作、多语句、注释一律拒绝

STS 默认是关的（`profiles/app.yaml` 的 `app.sparkThrift.enabled` 为 `false`），
需要单用户点查时才打开。

## 前端：7 个分析页面

| 路由 | 页面 | 展示 |
|---|---|---|
| `/overview` | 总览 | 核心指标卡、事件趋势、实时在线 |
| `/events` | 事件分析 | 事件量/用户数趋势、事件分布 |
| `/funnel` | 漏斗分析 | 注册→登录→浏览→下单→支付 五步 + 逐步流失 |
| `/distribution` | 分布分析 | 选主体/维度/区间 → 区间柱状图 + 占比表 |
| `/leaderboard` | 排行榜 | Top N + 名次 + 名次变化 |
| `/retention` | 留存分析 | 队列留存曲线 + **单用户点查** + 只读 SQL 控制台 |
| `/heatmap` | 点击热力 | 点击热力网格 + 格子排行 |

前端里有几处是**故意**把领域陷阱写在页面上的（而不是留给用户自己踩）：

- **UV 不能跨事件相加** —— 同一个人可能既登录又下单，把各事件的去重用户数加起来会大于真实用户数
- **分布分桶按 `bucketOrder` 排序**，不能按区间名字符串排
- **名次变化的空值表示"新上榜"，不是"下降 N 名"**
- **采用服务端返回的窗口**，不在客户端算"昨天" —— 分区是 UTC，浏览器是 UTC+8

## 部署拓扑

整套东西部署在 namespace **`advisor-bbt`**（`_helpers.tpl` 取 `.Release.Namespace`），
由单个 Helm chart 驱动（`deploy/helm/db-course/`）。同 namespace 内用短名互访：

| 服务 | 端口 | 角色 |
|---|---|---|
| `mysql-svc` | 3306 | ADS 结果表 + 实时表 + Hive 元数据库 |
| `redis-svc` | 6379 | 缓存 + 实时计数 |
| `kafka-svc` | 9092 | 消息队列 |
| `zookeeper-svc` | 2181 | Kafka 协调 |
| `hbase-master-svc` | 16000 / 16010 / 2181 | 维表（含内嵌 ZK） |
| `hive-metastore-svc` | 9083 | Hive 元数据服务 |
| `analytics-api-svc` | 8081 | 分析 API |
| `analytics-frontend-svc` | 80 | 前端（nginx） |
| `spark-thrift-svc` | 10000 | 单用户点查（app profile 默认开） |

对外入口是 nginx ingress，host `test2.bbt.sspu.edu.cn`（`ingress.analyticsHost`）。
spark / flink 的作业本身**不部署成常驻服务**：批作业由 `scripts/jobs/run-stage.sh`
渲染成一个 Job 提交，Flink 作业提交到常驻的 session 集群。

**建表由 Helm hook 负责**，`helm upgrade` 每次都会重跑（DDL 全是 `CREATE … IF NOT EXISTS`，
重跑无害）：

| 对象 | hook |
|---|---|
| Hive `ods/dwd/dws/ads` 四库 + ODS 各表 | `db-course-hive-init` |
| 数仓卷上的 `ods` / `hive-warehouse` 两个目录 + S3 上的 `jars` / `flink-checkpoint` 前缀 | `db-course-storage-init` |
| HBase `dim:user` / `dim:restaurant` / `dim:item` / `dim:id_map` | `db-course-hbase-init` |
| MySQL `db_course_analytics` + ADS 表 | `db-course-mysql-init` |

> Hive DDL 由 **hive 镜像**执行而不是 `spark-sql`：那个镜像才带 Hive CLI、metastore 配置，
> 也挂了数仓卷。DDL 里的 LOCATION 写成 `hdfs:///warehouse/...` 只是**占位形状**，
> hook 会把前缀替换成 chart 的 `warehouseRoot`（集群上就是 `file:///warehouse`），
> 所以同一份 DDL 也能在本地 docker-compose 的 HDFS 上跑。

## 时效与调度

整体时效 **T+1**：批腿处理"昨天"的数据（`run-stage.sh` 的默认窗口就是 `[yesterday, yesterday]`），
实时腿补当天的增量。

**批处理不由调度平台驱动** —— 作业走手工脚本 `scripts/jobs/run-all.sh` /
`run-stage.sh`。这是有意的：链路顺序必须显式可见、失败即停，出问题时也少一层要排查的间接。

## 监控

集群级的 Prometheus + Grafana（不由 chart 自己部署）。chart 里所有 pod 都带
`prometheus.io/scrape` / `prometheus.io/port` / `prometheus.io/path` 注解，靠自动发现被采集；
Grafana 看板与 exporter 在 `deploy/k8s/monitoring/`。应用侧用 Micrometer 暴露
`/actuator/prometheus`。
