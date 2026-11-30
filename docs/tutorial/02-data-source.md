# 实验 2 · 数据回放与采集

数据集是躺在磁盘上的**历史**文件，而实时链路的意义在于"正在发生的事"。回放器把
365 天的历史事件按时间轴重新"发生"一遍 —— Flink 的窗口、Redis 的在线计数、看板上的
实时曲线才有东西可算。它是这条链路上**唯一一个"造流量"的组件，但它造的不是假数据**：
每一条都是数据集里的真实事件。

链路本身很短：

```mermaid
flowchart LR
    CSV["PVC /data/events/dt=&lt;date&gt;/part-NN.csv.gz<br/>（数据集自带的分片形态，只读）"]
    R["回放器<br/>读 events 与 orders，按 event_time 近似有序，逐行吐 JSON"]
    LOG["滚动日志 replay-*.log<br/>（回放器与 Flume 之间的 emptyDir）"]
    F["Flume TAILDIR"]
    K["Kafka track-raw<br/>16 分区"]
    CSV --> R --> LOG --> F --> K
    K -.->|实验 3| FLINK["Flink TrackEventEtlJob"]
```

难点全在"两边怎么对齐"：一边是**哈希分片**的 CSV，一边是 Flume 的 **tail 语义**。
这份文档只讲这两件事，以及它们各自为什么要那么做。

> 全貌与数据集介绍见 [实验 1](./01-overview.md)；回放器产出的消费端见
> [实验 3 Flink 实时消费与 id-mapping](./03-flink-consumer.md)；
> 分层职责的全局视角见 [数据流全景](../architecture/data-flow.md)。

---

## 数据集在 PVC 上的样子

```text
/data
├── manifest.json                 # 行数 / 大小 / 每个文件的 sha256
├── events/
│   ├── dt=2025-11-26/
│   │   ├── part-00.csv.gz
│   │   ├── part-01.csv.gz
│   │   └── …                     # 每天 64 个 part
│   └── dt=2026-11-25/ …
├── parquet/
│   ├── users/                    # 批腿（实验 4）读的是这一份
│   ├── events/                   # 按 event_date 分区的列式文件
│   └── …                         # 共九张表
├── splits/{train,test}.txt       # 按时间切的训练/测试天数
└── sample/*_head1000.csv         # 每张表头 1000 行，方便先看一眼
```

**`manifest.json` 是这一版系统的"账本"**，回放和装载都围着它转：

- 它记录每张表的 `tables.<t>.rows`（行数），以及每个文件的 sha256（对**解压后**的字节算）。
- 批腿的 `DatasetToOdsJob` 拿 `tables.<t>.rows` 做**行数对账**：装载后的 `count(*)`
  必须等于它，否则作业以非 0 退出（见 [实验 4](./04-spark-ods.md)）。
- 文件有若干 MB（逐文件 sha256 占空间），但**判断只用到 `rows` 字段**。

同一份数据集在磁盘上有两种物理形态：`events/dt=<date>/part-NN.csv.gz` 是**逐行**的
CSV 分片（每天 64 个 part），`parquet/` 是**列式**的副本。回放器读的是前者，不是
`parquet/` —— 原因下一节就讲。

`orders/orders-part-NN.csv.gz`（64 个分片，59.4M 行）也是逐行 CSV，但它**不按日期分区**：
回放某一天的订单要把 64 个分片整表扫一遍，再按 `create_time` 的日期过滤。所以回放器把
订单**补在当天事件之后**，而不是插进事件的严格时间序里 —— 这是为省一次重排做的取舍，
`--tables events` 可以单独关掉它。

---

## 回放器：`scripts/dataset-replayer/`

一个零依赖的 Node 程序（`src/index.js` 是入口）。`package.json` 里
`"test": "node --test tests/"`，测试用 Node 内建的 `node:test`，不需要装任何东西。

### 为什么读 CSV.gz，而不是 Parquet

回放器的需求是"**逐行吐事件**"——按 `event_time` 顺序，一行一条，吐完就走。
Parquet 是**列式**存储，它的价值（列裁剪、谓词下推、压缩比）在这个场景一条都用不上，
反而要引一个 Parquet 读取器。而这个镜像刻意**不碰任何 npm 依赖**：`Dockerfile` 里
只 `COPY package.json ./` 和 `COPY src ./src`，根本没有 `npm install` 这一步 ——
内网构建机上没有外网也能出镜像。CSV 就不同：`src/csv.js` 里手写了一个 RFC4180
状态机（按状态机逐字符走，不 `split`——`properties` 是 JSON，里面本来就有逗号），
gzip 用 Node 自带的 `zlib` 就能解开，整条路零外部依赖。

所以分工是明确的：**列式数据留给 Spark（实验 4），逐行回放走 CSV**。这份 CSV 是数据集
自带的、和 `dt=` 目录一一对应的形态，回放器不需要自己再造一份。

`orders` 的 CSV 同理：数据集里的下单**不是埋点事件**（`event_name` 里没有 `order`），
回放器把一行订单**派生**成一条 `order` 事件（`event_id = order:<order_id>`，`properties`
里放订单状态、件数、实付金额）。这个 id 与 DWD 批腿从 `dwd_order` 派生出来的那条**逐字相同**，
两腿最终在 `dwd_event` 里按 `event_id` 去重收敛。

### 为什么要"近似有序"，而不是严格有序

数据集的 64 个 part 是**哈希分片，不是时间分片** —— 实测 `part-00` 的 73,327 行里有
5,534 处时间倒挂，`part-30` 的跨度是 19:41 → 13:12（跨了大半天）。所以简单的 k 路归并
（每路取一行比大小）得不到有序输出。

`src/replay.js` 的做法是"**读进一个有界的最小堆，堆满了才吐最小值**"：

- `bufferSize` 条事件之内严格有序，超出这个窗口的次序不做保证。
- 代价恒定（`bufferSize` 条事件占内存），`--buffer` 调大就把窗口调大。
- 乱序**如实计数**，最后打印在"乱序条数"里，不藏起来。

这个保证对下游够用：Flink 侧的水位线是 `forBoundedOutOfOrderness(5 秒)`，而且 MySQL
看板 sink 用的是**处理时间**窗口（[实验 3](./03-flink-consumer.md) 详解）—— 实时腿本来
就不依赖事件时间的严格有序。回放器保持大致有序，是为了让"看板跟着回放进度走"在语义上
说得通，而不是为了满足窗口。

### 公开列名怎样映射回内部 schema

`src/mapping.js` 是**唯一做改名的地方**。ODS 贴源层用的是数据集的公开列名，只有实时腿
要过 Flink，而 Flink 的事件模型是平台自己的字段名，所以改名只能发生在这里：

| 数据集列名 | 输出字段 | 说明 |
|---|---|---|
| `event_name` | `event_type` | 平台的历史字段名，Flink 的分支/统计按它走 |
| `properties` | `extra_data` | 同上 |
| `event_date` | （丢弃） | 分区列，拿它和 `event_time` 互相校验；不一致会被计数 |

时间也要规整：数据集是 UTC 的 `'YYYY-MM-DD HH:MM:SS'`，而 Flink 侧
`@JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS")`。`normalizeEventTime()` 补上 `T`
和毫秒。**不补的话 Flink 侧 `readValue` 直接抛异常 → 被当成畸形记录静默丢掉**，
表现为"Kafka 在进、Flink 一条不出"，极难查。

另外两条纪律：

- **空串一律变 `null`**：数据集用空串表示"这个字段没有值"，而 JSON 里 `null` 才是不存在。
  Flink 侧两者都进不了分支，但 `null` 在 Hive 里是 `NULL`、空串是 `''`，到 DWS 做
  `count(distinct)` 时口径就分了叉。
- **缺必需列就硬失败**：`buildIndex()` 要求 `event_id` / `event_name` / `event_time` 必须在，
  其余列缺了只警告（数据集版本迭代时多一列少一列不该让回放器起不来）。

### 为什么要 tmp + rename 写滚动日志

`src/sink.js` 的 `RollingNdjsonWriter` 不是往"一个永远增长的 `events.log`"里写，而是攒到
`--roll-mb`（默认 64 MB）就 close + rename 成一个新文件：

```text
.replay-20261130T101530Z-000.tmp   ← 正在写（点开头，Flume 的 glob 匹配不到）
replay-20261130T101530Z-000.log    ← 写完 rename 过来，从这一刻才可采
```

原因是 **Flume 的 TAILDIR 语义**：它会在文件刚建、内容还只有半行的时候就追上去，
并按 `idleTimeout` 判定"这条写完了"然后关掉它 —— 之后再往同一个文件追加，那部分就
永远丢了。**滚动 + rename 让每个 `.log` 都是完整且终态的**：Flume 追上就追上了。
代价是采集延迟多一个滚动周期（64 MB ≈ 6 秒）。

顺带一个细节：Flume 侧 `deletePolicy=immediate`，读完即删。日志目录是 pod 内的
`emptyDir`，不删会把节点磁盘撑满 —— 而节点磁盘满会连带驱逐**同节点上的其它 pod**
（包括 MySQL），不是只坏这一个。

### 主要参数

`node src/index.js` 认这些参数（`index.js` 顶部的 `USAGE` 就是权威列表）：

| 参数 | 含义 |
|---|---|
| `--data-root DIR` | 数据集根目录，默认 `/data` |
| `--out DIR` | 输出目录，默认 `/var/log/db-course/track` |
| `--dt-from` / `--dt-to` | 起始/结束日期 `YYYY-MM-DD`（含），按 `dt=` 目录裁剪 |
| `--tables LIST` | 回放哪几张表，逗号分隔：`events,orders`（默认两张都放）。`events` 必选 —— 日期窗口是从 `events/dt=*` 列出来的；`--tables events` = 不回放下单 |
| `--speed N` | 加速倍数，`3600` = 1 秒回放 1 小时事件时间（可写 `3600x`）；`0` = 尽快 |
| `--rate N` | 每秒最多吐 N 条（默认 0 = 不限），护集群用 |
| `--buffer N` | 排序缓冲条数（默认 200000，0 = 不缓冲）|
| `--roll-mb N` | 单文件滚动阈值 MB（默认 64）|
| `--max-events N` | 吐 N 条后停止（冒烟测试）|
| `--loop` | 放完一轮回到起始日期继续 |
| `--dry-run` | 只解析、只统计，不写文件 |
| `--progress-sec N` | 进度打印间隔秒数（默认 10，0 = 不打印）|

两个节奏闸门（`src/pacer.js`）取更慢的那个：`--speed` 是"让课堂上的看板能看着数字往上
跳"；`--rate` 是"回放器不限速时能把 Kafka 打成背压，最后表现成回放器卡住（其实是被
下游堵住了）"。注意 `--speed` 是**上限不是下限**：读盘和解析跟不上时不会额外拖慢，
跑满为止。

为什么要 `--dt-from/--dt-to`：整份数据集 16.9 亿条事件，按实测约 1.8 万条/秒要跑 26 小时；
上课演示只回放一天（约 460 万条）就够了。

---

## Flume：把日志采到 Kafka

Flume 作为**回放器的 sidecar 跑在同一个 pod 里**（`deploy/helm/db-course/templates/app/replayer.yaml`）。
这不是随手选的：

- 两个容器中间那份滚动日志是 **`emptyDir`（本地卷）**，**跨 pod 挂不上**；
  合在一个 pod 里才能共享。
- 顺带也让"采集"这件事和"生产"这块拼图贴在一起看得见。

配置本身（`config/flume-track.conf` 是可读版，集群里的 ConfigMap 是同一份，只差
`kafka.bootstrap.servers` 从 `localhost:9092` 换成 `kafka-svc` 的 FQDN）：

```properties
# ---- Source: TAILDIR ----
a1.sources.r1.type = TAILDIR
a1.sources.r1.filegroups.g1 = /var/log/db-course/track/replay-.*\.log
a1.sources.r1.positionFile = /opt/flume/checkpoint/taildir_position.json
a1.sources.r1.deletePolicy = immediate

# ---- Channel: memory ----
a1.channels.c1.type = memory
a1.channels.c1.capacity = 1000000

# ---- Sink: Kafka ----
a1.sinks.k1.type = org.apache.flume.sink.kafka.KafkaSink
a1.sinks.k1.kafka.topic = track-raw
a1.sinks.k1.kafka.producer.compression.type = none
```

三处关键选择，理由都写在那份带注释的配置里：

- **TAILDIR 而不是 spooldir**。spooldir 的语义是"整个文件读完就标记为已消费
  （重命名加 `.COMPLETED`）"，之后再往同一个文件追加的内容**永远不会被读到**。
  TAILDIR 按 inode+offset 记住读到哪里（`positionFile`），追加多少读多少，进程重启
  不重复、不丢。glob 只匹配已经 rename 完的 `replay-*.log`，正在写的 `.tmp` 看不见。
- **memory channel 而不是 file channel**。数据源是可重放的（数据集就在 PVC 上，
  重跑一遍就能补齐），丢几秒没有不可恢复的后果；而 file channel 要再占一份同量级磁盘，
  且它的 fsync 是这条链路最慢的一环。**代价也写清楚**：Flume 进程被杀，channel 里
  没送出去的那批就没了 —— 这是刻意的教学取舍，不是疏漏。
- **Kafka 压缩用 `none`**。排障时最常用的动作是 `kafka-console-consumer` 和用轻量
  客户端抽检，而多数轻量客户端解不了 snappy（报 `Snappy compression not implemented`）。
  内网带宽不是瓶颈，换可观测性是划算的。

Kafka 侧 topic `track-raw` 是 **16 分区**（`config/kafka-setup.sh`），对应 Flink 的并行度。

> 重复消费怎么算：回放器重启会从当天的开头重放（`--dt-from` 不变的话），Flink 侧靠
> `group-offsets` + DWD 层按 `event_id` 去重兜底。"至少一次"对下游意味着什么，
> 正是 [实验 5](./05-spark-dwd.md) 要讲的东西。

---

## 你要做什么

回放器默认是**关着的**（它是个常驻生产者，只在讲实时腿这一节开）：

```bash
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt \
  -f deploy/helm/db-course/profiles/infra.yaml \
  -f deploy/helm/db-course/profiles/app.yaml \
  --set app.replayer.enabled=true \
  --set app.replayer.dtFrom=2025-11-26 --set app.replayer.dtTo=2025-11-26
```

1. 先 `--dry-run` 跑一天，看回放器能读出多少条、乱序多少条、分区日期不一致多少条。
2. 真跑一天（读也不写的冒烟版本），确认日志文件能滚动出来、Flume 能采进 Kafka。
3. 在 Kafka 里抽几条，确认它们就是数据集里的事件、字段名已经改过
   （`event_name` 变成了 `event_type`）。

顺带把回放器的单元测试跑一遍 —— 那条"part 之间表头不一致时硬失败"的用例值得读：
数据集版本迭代时多一列少一列只该警告，但**表头不一致必须停**，宁可停，也不要按错位
去解释数据。

---

## 怎么验证

```bash
# 1) 回放器只解析不写，先看规模、乱序条数和日期不一致条数
kubectl exec -n advisor-bbt deploy/dataset-replayer -c replayer -- \
  node /app/src/index.js --data-root /data --dry-run \
  --dt-from 2025-11-26 --dt-to 2025-11-26

# 2) 日志目录在滚动（只有 .log，没有半截 .tmp 被采）
kubectl exec -n advisor-bbt deploy/dataset-replayer -c replayer -- \
  ls -lh /var/log/db-course/track | tail
```

`--dry-run` 的报告里有四个数必须会看（下面是一个示意，具体数字以你跑出来的为准）：

```text
[replayer] 事件总数        4635674
[replayer] 乱序条数        1234（排序窗口外）
[replayer] 分区日期不一致  0
[replayer] 匿名事件        690000（user_id 为空，device_id 一定有）
[replayer] 订单事件        163000（orders 派生的 order 事件，event_id = order:<order_id>）
```

- **事件总数**应当和 `manifest.json` 里 `tables.events.rows` 除以 365 的数量级相符
  （17 亿条事件摊到 365 天，一天约 460 万条）；
- **乱序条数**非 0 是正常的（哈希分片），但应当是总量的很小一部分；
- **分区日期不一致**应当恒为 0。一旦不为 0，说明 `dt=` 目录和 `event_time` 的日期对不上，
  时区口径已经漂了 —— 这是"所有下游指标整体偏 8 小时"的源头；
- **匿名事件**约占 15%。它们没有 `user_id`，但 `device_id` 一定有 —— Flink 侧先按
  `device_id` 查 `dim:id_map` 补回 `user_id`，补不回来才保持匿名（见实验 3）。
- **订单事件**的量级是当天订单数，`--tables events` 时为 0。

```bash
# 3) Kafka 里确实进了数据，而且能直接读（compression=none 的原因）
kubectl exec -n advisor-bbt kafka-0 -- \
  kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic track-raw --from-beginning --max-messages 3

# 4) 本地把回放器的单元测试跑一遍（Node 内建 test，无需安装依赖）
cd scripts/dataset-replayer && npm test
```

第 3 步的输入里应当能看到 `"event_type": "page_view"` 这样的字段 —— 那是回放器改过名
之后的样子，和数据集原始 CSV 里的 `event_name` 已经不是一个列名了。当天订单回放完后
还会出现 `"event_type": "order"`、`"event_id": "order:<order_id>"` 的行。

---

## 观察与思考

1. 回放器为什么读 CSV 而**不**读 `parquet/`？如果换成读 Parquet，会多出什么依赖、
   又能省掉什么？（提示：回放是逐行还是逐列？）
2. `--buffer` 从 200000 调到 0 会怎样？调到 5000000 又会怎样？
   （提示：内存是 O(buffer) 的，而乱序窗口只会变大，不会变小）
3. 滚动日志为什么必须"先写 `.tmp` 再 rename"？如果直接写 `replay.log` 并一直追加，
   Flume 会以什么方式**安静地**丢掉数据？
4. memory channel 丢数据这件事，为什么在这里可以接受？如果这条链路的源是不可重放的
   （比如线上的真实埋点），同样的选择还成立吗？

下一步 → [实验 3 Flink 实时消费与 id-mapping](./03-flink-consumer.md)。
