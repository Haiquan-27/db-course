# 实验 4 · ODS 装载

批腿的起点。数据集是**别人给的**九张表的 Parquet，堆在一只只读的 NFS 卷上。
ODS 装载只做三件事：**贴源**（列名不改、类型不改、不去重）、**重写文件**（把小文件换成
大文件）、**对账**（装完的行数必须和账本对得上）。三件事里任何一件没做，下游每一层都得
为它付出代价。

对象是 `db-course-spark/src/main/scala/com/db/course/spark/DatasetToOdsJob.scala`。

```mermaid
flowchart LR
    P["PVC offline-dataset-nfs<br/>/data/parquet/&lt;table&gt;<br/>8,629 个小 parquet（zstd）"]
    M["/data/manifest.json<br/>tables.&lt;t&gt;.rows"]
    J["DatasetToOdsJob<br/>Spark on k8s"]
    subgraph ODS["s3a://db-course/warehouse/ods"]
        direction TB
        T1["users / restaurants / menu_items / orders<br/>order_items / reviews / ad_impressions / ad_clicks"]
        T2["events<br/>ORC · 按 dt 分区"]
        T3["track_stream（实时腿写，本作业不碰）"]
    end
    P --> J
    M -.->|对账| J
    J --> ODS
```

> 上游的实时腿见 [实验 3](./03-flink-consumer.md)；ODS 之后的第一层是
> [实验 5 DWD](./05-spark-dwd.md)，两腿就在那里按 `event_id` 合并。

---

## 为什么必须重写文件（这个作业存在的唯一理由）

数据集在 PVC 上有两种物理形态。回放器读的是 CSV（每天 64 个 part）；**这个作业读的是
`parquet/`** —— 其中 `events` 是 365 天 × 23 个分片 ≈ 8,395 个文件，九张表合计
**8,629 个小 parquet**，平均每个几 MB。

直接把它当数仓表用的后果是两重的：

- **查询端**：每次查询都要开几万个 task，光调度开销就压死后端。一个"扫一天"的查询会变成
  "扫一天，再加几万次任务启动"。
- **写入端**：集群的 S3 网关在小文件 PUT 上是瓶颈（实测约 1.5 个文件/秒封顶，而且对象越多
  越慢）。按这个速率，把 8,629 个文件搬到对象存储要按小时计。

重写成 ~256 MB 的大文件之后，**文件数下降两个数量级**，下游每一层都受益：
DWD 扫得更快、DWS 的 shuffle 更少、ADS 的任务数正常。这就是这一层的全部价值 ——
它不做业务加工，只做"把文件的形状改对"。

顺手一件副产品：ODS 用 ORC 存，`count(*)` 只读 footer 的行数统计、不扫数据，
所以 17 亿行的表上做对账也是秒级 —— 这让"每张表都数一遍"从昂贵变成免费。

---

## 你要做什么

1. 先 `--dry-run` 看**计划**：每张表打算写出几个文件，是怎么算出来的。
2. 真跑一遍（可以先用 `--tables` 只装一张小表，比如 `users`，几十秒就完）。
3. 读作业自己打印的**装载报告**，确认每张表都是 `OK` 而不是 `MISMATCH`。
4. 想清楚一件事：为什么这一层**不许去重**，哪怕你明知数据集里有重复。

```bash
# 只装一张表 + 只看计划（不真跑）：先把"输出文件数怎么算"看明白
bash scripts/jobs/run-stage.sh dataset-to-ods --dt-from 2025-11-26 --dt-to 2026-11-25 --dry-run

# 真装（events 是分区表，dt 窗口只对它有意义；不给就整份装）
bash scripts/jobs/run-stage.sh dataset-to-ods --dt-from 2025-11-26 --dt-to 2026-11-27
```

---

## 这个 stage 在 `run-stage.sh` 里长什么样

批处理不由任何调度平台驱动，是手工脚本。`run-stage.sh` 顶部那张 `case "$STAGE"` 就是
"每个作业吃什么参数、给多少资源"的全部：

```bash
dataset-to-ods)
  JOB_CLASS=com.db.course.spark.DatasetToOdsJob
  DEADLINE=43200
  EXEC_INSTANCES=10; EXEC_CORES=4; EXEC_MEM=8g; DRIVER_MEM=8g
  DRIVER_REQ_CPU=4; DRIVER_REQ_MEM=6Gi; DRIVER_LIM_MEM=12Gi
  DATASET_PVC=1; S3A_COMMITTER=magic; PACKAGES=""
  ARGS="--dataset-root /data --target-file-mb 256"
  ;;
```

三处值得单独看：

- **`DATASET_PVC=1`**：只有这个 stage 需要把数据集卷挂给 **executor**
  （`spark.kubernetes.executor.volumes...claimName=offline-dataset-nfs`，只读）。
  driver 侧是所有 stage 都挂的（挂一个只读目录不花钱），executor 侧是按需加。
- **`S3A_COMMITTER=magic`**：见下面"S3 上的 commit"一节，这是把整月装载从 40 分钟
  commit 降到几分钟的关键。
- **资源给得最宽（10 个 executor / 12 小时 deadline）**：重写文件是纯 I/O 的活儿，
  多给 executor 直接换吞吐；deadline 长是因为在 rustfs 上删 + 写 8,629 个文件
  比正常对象存储慢一个量级。

作业自己的参数：

| 参数 | 默认 | 作用 |
|---|---|---|
| `--dataset-root` | `/data` | 数据集根目录（PVC 挂载点） |
| `--parquet-subdir` | `parquet` | 根目录下放列式数据的子目录 |
| `--manifest` | `<root>/manifest.json` | 对账依据 |
| `--ods-db` | `ods` | 目标库 |
| `--target-file-mb` | `256` | 非分区表的单个输出文件目标大小 |
| `--tables` | 全部 | 只装这几张（逗号分隔） |
| `--dt-from` / `--dt-to` | 空 = 全量 | 只对 `events`（唯一的分区表）有意义 |
| `--skip-verify` | 关 | 跳过装完的 `count(*)` |
| `--dry-run` | 关 | 只打印计划 |

装表顺序写死在 `ALL_TABLES` 里，**小的先**：

```scala
private val ALL_TABLES = Seq(
  "users", "restaurants", "menu_items",
  "orders", "order_items", "reviews",
  "ad_impressions", "ad_clicks", "events"
)
```

这不是强迫症：环境有问题（PVC 没挂上、`hive-ddl.sql` 没跑过）时，在 `users`（100 万行）
上就炸，而不是跑了两个小时到 `events`（17 亿行）才炸。

---

## 怎么读：列来自 metastore，不来自源文件

这是这个作业里**最反直觉、也最重要**的一段。作业不按源文件的列来写目标表，而是反着来：

```scala
val cols = spark.catalog.listColumns(target).collect()
require(cols.nonEmpty, s"$target 不存在或没有列 —— hive-ddl.sql 跑过了吗？")
val partCols = cols.filter(_.isPartition).map(_.name)
val dataCols = cols.filterNot(_.isPartition).map(_.name)
```

然后：

```scala
val missing = (dataCols ++ partCols).filterNot(src.columns.contains)
require(missing.isEmpty,
  s"$t: 源数据缺少目标列 ${missing.mkString(", ")} —— " +
    s"要么 DDL 改了列名，要么源路径指错了。不要改这里的映射，改 hive-ddl.sql。")
```

为什么这么写？因为 **`INSERT ... SELECT` 是按位置匹配的**，漂移一列不报错、只是数字全错。
以 metastore 里的目标列为准，就把"列错位"这类静默事故变成了"改名即报错"。
`config/hive-ddl.sql` 是列定义的唯一出处（ODS 层用数据集的**公开列名**，
不做任何改名 —— 贴源层的价值就在于能和原始数据逐列对上）。

两处具体处理：

- **`event_date` → `dt`**：源里分区列叫 `event_date`，目标里统一叫 `dt`。
  只在源有 `event_date` 且目标是分区表时才改名。
- **`hive-ddl.sql` 有两份，必须逐字节一致**：`config/hive-ddl.sql`（本地用）与
  `deploy/helm/db-course/files/hive/hive-ddl.sql`（集群 helm hook 用）。CI 有 diff 检查，
  改一份忘了另一份会红。作业按前者建的表、集群按后者建的表，漂移了就会得到两张
  列不一致的表，而且是位置匹配，不报错。

顺带一个不显眼但必须做对的点：**源用路径自己解析文件系统**。

```scala
val srcFs = new Path(srcPath).getFileSystem(spark.sparkContext.hadoopConfiguration)
```

不能图省事用默认 FS —— 集群里 `fs.defaultFS` 是 `s3a://db-course`，拿它去找 `/data`
（本地 PVC）会找不到。这是"同一个作业里同时读本地卷和对象存储"必然遇到的岔路。

---

## 输出文件数：按字节数算，不拍脑袋

```scala
private def planPartitions(...): PartitionPlan = {
  if (partCols.nonEmpty) {
    PartitionPlan(-1, s"按 ${partCols.mkString(",")} 重分区（每个分区 1 个文件）")
  } else {
    val bytes = sourceBytes(spark, srcPath)
    val target = math.max(1L, targetFileMb) * 1024L * 1024L
    val n = math.max(1, math.ceil(bytes.toDouble / target).toInt)
    PartitionPlan(n, s"${human(bytes)} ÷ ${targetFileMb}MB ⇒ $n 个文件")
  }
}
```

两条路：

- **非分区表**：`n = ceil(源字节数 / 目标文件大小)`。源目录里的文件大小直接跟数据集落盘时
  一致，比从 manifest 里的 gzip 字节数推算准（编解码不同，差得不是一点）。
- **分区表（events）**：`repartition(dt)`，**每个 dt 恰好 1 个文件**。

为什么分区表要 `repartition(dt)` 而不是 `COALESCE(n)`：

```text
COALESCE(n) 只减 task 数，不减"每个 task 写它见到的所有分区"这个事实，
结果是 n × 分区数 个小文件。
repartition(dt) 先按分区键打散，保证一个 dt 只由一个 task 写，
才是真的"一天一个文件"。
```

代价是一次全量 shuffle。单日补数时数据本来就只有一天，这个 shuffle 可以忽略；
全量装载时它是这个作业最贵的一步之一 —— 但那正是"把 23 个文件并成 1 个"必须付的钱。

### 写：`INSERT OVERWRITE` + 动态分区

```scala
val selectList = (dataCols ++ partCols).map(c => s"`$c`").mkString(", ")
spark.sql(s"INSERT OVERWRITE TABLE $target $partitionClause SELECT $selectList FROM __ods_source")
```

- 列名统一带反引号：`city` / `status` 这类列名在 SQL 里是常见关键字风险点。
- **`INSERT` 是命令，不是惰性 DataFrame**：`spark.sql()` 调用时就已经执行完，
  所以行数不能从返回值里取 —— 行数由调用方 `count` 目标表来对账。
- 作业显式设了 `spark.sql.sources.partitionOverwriteMode=dynamic`。默认的 static 语义是
  "覆盖整张表"，**补一天会删掉另外 364 天**；dynamic 只覆盖本次写到的分区。
- 还有一行必须写明：

  ```scala
  .config("spark.sql.hive.convertMetastoreOrc", "true")
  ```

  这是让 ORC 外表走 Spark 的 datasource 写入路径。它**一旦为 false 就退回 Hive 的
  committer，下面那套 S3A committer 全部失效** —— 而失效的表现只是"慢"，不是"错"，
  所以最容易在调优时被人改掉，改完还以为自己优化了。

---

## S3 上的 commit：为什么必须换 committer

默认的 Hadoop `FileOutputCommitter` 在 job 提交时**逐文件 rename**：先写
`_temporary/0/task_*/`，提交时 rename 到 `.spark-staging-<uuid>/`，最后再 rename 到表根。
在 HDFS 上 rename 只是改元数据（毫秒）；在 S3 上 rename 是**服务端 COPY + DELETE**，
是真拷贝。这台集群的 S3（rustfs：NFS 数据盘 + 纠删集）元数据操作还特别慢 ——
实测整月 ODS 装载（744 个分区 / 561 个文件）两轮 rename 花了 40+ 分钟，而读 + 写本身
只有 22 分钟。**一半以上的时间花在"把文件挪来挪去"。**

所以 `run-stage.sh` 里 `S3A_COMMITTER=magic` 时会加这几行：

```properties
spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a=org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory
spark.hadoop.fs.s3a.committer.name=magic
spark.hadoop.fs.s3a.committer.magic.enabled=true
```

magic committer 让 task 直接把最终 key 的 `.pending` 分片上传，提交时用**最终 key**
完成 multipart（`CompleteMultipartUpload`）—— **没有任何 copy / rename**。
A/B 实测（120 分区、同数据）：**245s → 45s**，落盘结果一致。
前提是对象存储支持"用另一个 key 完成 MPU"（S3 语义，rustfs 实测可用）。

还有一行与它配套，容易被漏掉却一定会踩：

```properties
spark.hadoop.fs.s3a.multiobjectdelete.enable=false
```

`overwrite` 时的批量删除会挂在 multi-object delete 上（删几千个对象时**挂起**，
不是报错）。这台网关后面是 NFS，逐个删慢但会完成，所以宁可关掉批量删除。

---

## 对账：行数必须等于账本，而且**不许在 ODS 去重**

装完每张表都数一遍，和 `manifest.json` 的 `tables.<t>.rows` 比：

```scala
val actual = if (skipVerify) -1L else spark.table(target).count()
val diff = if (actual < 0) None else Some(actual - expected)
```

差异非 0 时**作业以非 0 退出**：

```scala
val bad = results.filter(r => r.diff.exists(_ != 0))
if (bad.nonEmpty) {
  System.err.println(s"[DatasetToOdsJob] 对账失败 ${bad.length} 张表: ${bad.map(_.table).mkString(", ")}")
  sys.exit(1)
}
```

理由是：数仓里装错的行数会一路传到 ADS 的每一个指标上，**越晚发现越贵**。
在 ODS 这一层卡住，比在"前端出来的图看着有点怪"那一层发现便宜几个数量级。

### 为什么这一层不去重

数据集本身有约 **0.3% 的事件是重复上报的**（同一个 `event_id` 出现两次）。你在这一层
看到了，很想顺手 `dropDuplicates` —— 不要：

- **对账的依据是"行数相等"**。ODS 去重之后 `count(*)` 永远小于 manifest 的行数，
  对账这条唯一的自证手段就废了。
- **ODS 的职责是"贴源"**：数据集里有什么就存什么，重复的行也一行不少。
  一旦这里做了判断，后面就再也分不清"少的那部分是被去掉了，还是压根没装进来"。
- 去重是**DWD 层的事**，而且那里有明确规则（批腿优先、`ORDER BY _prio, event_time`），
  见 [实验 5](./05-spark-dwd.md)。

顺带一条：`manifest.json` 读不到就拒绝装载。对账是这个作业的核心，**没有账本就别装** ——
装出一份"看起来对"的数据比报错更糟。

---

## 两条腿在这里第一次见面

ODS 里除了八张数据集表，还有一张 `ods.track_stream` —— 那是 [实验 3](./03-flink-consumer.md)
的 Flink 作业写的。它和 `ods.events` 的关系是刻意设计的：

```sql
-- ods.events（批腿，本作业写）
... 23 列 ...
PARTITIONED BY (dt DATE)
STORED AS ORC
TBLPROPERTIES ('external.table.purge'='false');
```

```sql
-- ods.track_stream（实时腿，Flink 写）
-- 与 ods.events **同 23 列**，后面追加 5 个 HBase 富化列 + 1 个身份归一列（共 29 列）
... 23 列 ... , user_city, user_gender, user_price_level, register_channel, restaurant_cuisine,
user_id_mapped
PARTITIONED BY (dt DATE)
STORED AS PARQUET
TBLPROPERTIES ('external.table.purge'='false');
```

同 23 列是**为了让 DWD 能直接把两腿 `UNION ALL` 起来按 `event_id` 去重**，
不用为实时腿单写一套逻辑 —— 两腿都用 `COALESCE(原 user_id, 映射补回的 id)` 归一身份。
差异是设计的一部分，不是没对齐：

| | 批腿 `ods.events` | 实时腿 `ods.track_stream` |
|---|---|---|
| 格式 | ORC | PARQUET（Flink 的 bulk sink 决定的） |
| `event_time` | TIMESTAMP | **STRING**（Flink 落盘就是文本；Spark 以文件 schema 为准，声明成 TIMESTAMP 只会自欺） |
| 那 5 个富化列 | 全为 NULL，DWD 里 join 维表补 | Flink 用 HBase 点查盖好 |
| `user_id_mapped` | 无此列：DWD 里 join `dwd.dwd_id_map` 补 | Flink 查 `dim:id_map` 按 `device_id` 补回匿名身份 |
| 谁写 | 本作业 | Flink 作业 |
| 新分区发现 | 作业自己写分区 | 要 `MSCK REPAIR TABLE` |

还有一个共同点值得记住：**两张表都是 `EXTERNAL` 外表，且 `external.table.purge=false`**。
`DROP TABLE` 不会删文件 —— 默认值是 true，那是"drop 顺手把几十 GB 数据一起抹掉"的
经典事故现场，所以这里显式关掉。

---

## 怎么验证

### 1. 先看计划，不写东西

```bash
bash scripts/jobs/run-stage.sh dataset-to-ods --dt-from 2025-11-26 --dt-to 2026-11-27 --dry-run
```

作业会按表打印一行计划，形如 `${human(bytes)} ÷ 256MB ⇒ N 个文件`（非分区表）
或 `按 dt 重分区（每个分区 1 个文件）`（events）。**先算出来的是文件数，这就是这一层的产出。**

### 2. 看作业自己的装载报告

```bash
kubectl logs -n advisor-bbt -l stage=dataset-to-ods --tail=200
```

```text
[DatasetToOdsJob] ================ 装载报告 ================
table                expected         actual  status   plan
users                 1000000        1000000  OK       (源字节) ÷ 256MB ⇒ N 个文件
restaurants             20945          20945  OK       …
…
events             1692021160     1692021160  OK       按 dt 重分区（每个分区 1 个文件）
[DatasetToOdsJob] 合计 3111695034 行（manifest 期望 3111695034）
```

（`plan` 一列里的源字节数是运行时算出来的，这里只是示意它长什么样；
九张表 `expected` 之和应当是 3,111,695,034 —— 这个数是数据集九张表行数的和，可以自己核。）

三件事必须会看：

- `status` 一列全是 **`OK`**，出现 `MISMATCH` 就是行数对不上，要停下来查；
- `plan` 一列里 events 应当是 `按 dt 重分区（每个分区 1 个文件）`；
- 合计那行的两个数必须**一模一样** —— 这是这份数据"没装丢、没装重"的唯一证据。

### 3. 分区是不是真的注册进 metastore 了

```bash
kubectl exec -n advisor-bbt mysql-0 -c mysql -- mysql -uroot -proot -e \
  "select count(*) as partitions from hive_metastore.PARTITIONS p
     join hive_metastore.TBLS t on t.TBL_ID = p.TBL_ID where t.TBL_NAME='events';"
```

窗口里有多少个 dt，这里就该有多少个分区。**外表不会自动发现分区目录** ——
分区数少了说明写出去的 `dt=` 目录没被 metastore 认出来。

> 为什么不用那个只读 SQL 控制台来点数：`ods` **不在它的库白名单里**（白名单是
> `dws` / `dwd` / `ads`，见 [实验 8](./08-query-service.md)）。ODS 层是 Spark 作业的
> 私有领域，要查就用作业自己的报告 + metastore，这也正是"对账内建在作业里"的价值。

### 4. 补一天不会动别的天

```bash
bash scripts/jobs/run-stage.sh dataset-to-ods --dt-from 2026-11-01 --dt-to 2026-11-01
```

跑完再去数 `2026-11-25` 那天的行数，应当和补数之前**一位不差**
（`partitionOverwriteMode=dynamic` 的功劳）。顺手体会一下这次重跑的耗时大头在哪儿 ——
如果 `S3A_COMMITTER` 忘了给 `magic`，"读 + 写"只要几分钟而 commit 要几十分钟。

---

## 观察与思考

1. `--target-file-mb` 是 256。调成 1024 会怎样？调成 16 又会怎样？
   （提示：一端是"文件太少、并行度上不去 + 单文件太长难重试"，另一端是"又回到小文件问题"。
   而 events 是分区表，这个参数对它**无效** —— 为什么？）
2. 为什么"输出文件数"要按**源数据字节数**算，而不是按行数估、或者干脆写死一个数？
   换成按行数算，哪几张表会估偏？
3. ODS 为什么不去重？如果产品经理坚持"ODS 里不想看到重复行"，你会把去重放在哪一层、
   用什么规则？（提示：数据集里两条重复行的差异可能不止一处）
4. `spark.read.parquet` 读的是源文件 schema，而表的列定义来自 metastore。这两者不一致时
   作业是怎么发现的？如果**列名一样但类型不一样**（比如 `duration_ms` 源里是 string、
   DDL 里是 INT），这一步能挡住吗？
5. 如果在 ODS 装载时把 `event_name` 顺手改成 `event_type`（"和实时腿统一一下"），
   对账还能做吗？以后和原始数据集对数时要多做什么？

下一步 → [实验 5 Spark DWD 明细层](./05-spark-dwd.md)：两腿的数据在那里合并、去重，
口径就在那一层被钉死。
