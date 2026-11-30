# 实验 3 · Flink 实时消费与 id-mapping

[实验 2](./02-data-source.md) 把事件采进了 Kafka，这个实验讲它们怎么被**加工**。
加工这件事分两半：

- **身份归一 + 富化**：事件里只有 `user_id` / `device_id` / `restaurant_id` 这样的**标识**，
  没有"这个人是什么人、这家店是什么菜系"。而且约 15% 的事件 `user_id` 为空 ——
  先用 HBase `dim:id_map` 按设备补回身份，再用 HBase `dim:user` / `dim:restaurant`
  把属性**盖章**到事件上。这一整套就是课程口径里的 **id-mapping**。
- **分流**：同一份富化后的流要喂给四个下游，它们对"怎么落、落成什么形状"的要求完全不同。

对象是 `db-course-flink/src/main/java/com/db/course/flink/` 下的这些类。
作业入口 `TrackEventEtlJob`，跑在常驻的 Flink session 集群上（Flink 1.13.6）。

```mermaid
flowchart LR
    K["Kafka track-raw<br/>16 分区"]
    S["TrackEventDeserializationSchema<br/>JSON → TrackEvent"]
    W["水位线<br/>forBoundedOutOfOrderness(5s)"]
    E["DimEnrichmentFunction<br/>dim:id_map 归一身份 → dim:user / dim:restaurant 盖章"]
    K --> S --> W --> E
    E --> C1["Sink 1 · Kafka track-clean"]
    E --> C2["Sink 2 · Parquet<br/>ods.track_stream（按 dt 分桶）"]
    E --> C3["Sink 3 · Redis<br/>INCR / ZINCRBY / PFADD"]
    E --> C4["Sink 4 · MySQL<br/>t_rt_event_stats_daily / _hourly"]
    H["HBase dim:*<br/>（id-map + dim-to-hbase 灌的）"] -.->|Get| E
```

> 上游见 [实验 2 数据回放与采集](./02-data-source.md)；这条腿写的 `ods.track_stream`
> 怎么和批腿在 DWD 合并见 [实验 5](./05-spark-dwd.md)。

---

## 你要做什么

1. 把作业提交到 session 集群，确认它在 RUNNING、四个出口都在出数。
2. 读懂 `DimEnrichmentFunction` 的缓存策略（LRU + 负缓存 + 先归一身份再盖章），
   并学会从 **accumulator** 上判断补回和富化是真好还是假好。
3. 对着四个 sink 各问一句"为什么是这个形状"，尤其是 Parquet 那个 sink 的两个历史坑。
4. 用 Redis / MySQL 直接查一次，确认实时看板上的数字真的来自这条链路。

```bash
# 前置：两张 HBase 维表先灌好 —— 否则补不回 user_id、富化也全是 null（两者都不报错）
bash scripts/jobs/run-stage.sh id-map
bash scripts/jobs/run-stage.sh dim-to-hbase

# 提交作业（往常驻 session 集群提交，不是起一个新集群）
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
kubectl logs -n advisor-bbt -l app=flink-submit --tail=100
```

**标准顺序是"先起 ETL 作业，再灌数据"**。作业的 `--start-position` 是 `group-offsets`，
而 session 集群的 `high-availability: NONE`：`group.id` 的位点存在 Kafka 里，JM 重启不丢；
反过来用 `earliest` 的话每次 JM 重启都会从头重放，`ods.track_stream` 会重复。

---

## `main()` 里依次做的六件事

`TrackEventEtlJob.main` 很短，但每一段都对应一个取舍：

| # | 做什么 | 为什么 |
|---:|---|---|
| 1 | `ParameterTool` + `setGlobalJobParameters` | `DimEnrichmentFunction.open()` 里要拿 HBase 地址。不这么做就只能把 ZK 地址硬编码进类里，换个环境就得改代码重编译 |
| 2 | Checkpoint：120s / `EXACTLY_ONCE` / `RETAIN_ON_CANCELLATION` | 无界作业的落盘靠 checkpoint；取消作业时保留 checkpoint 便于排查 |
| 3 | Kafka Source | `group.id=flink-track-etl`，`auto.offset.reset=latest` |
| 4 | 过滤 + 水位线 | 见下 |
| 5 | `map(DimEnrichmentFunction)` | id-mapping，算子 uid `dim-enrichment` |
| 6 | 四个出口 | 见下 |

Checkpoint 的几个参数不是抄来的，它们互相咬合：

```java
env.enableCheckpointing(120000);                                        // 2 分钟一次
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(60000);         // 两次之间至少隔 1 分钟
env.getCheckpointConfig().setCheckpointTimeout(600000);                 // 超时 10 分钟
env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);               // 不叠
env.getCheckpointConfig().enableExternalizedCheckpoints(
        CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
```

Parquet 是 **bulk sink**：文件只在 checkpoint 完成时才 finalize 可见。所以**作业刚起的
头两分钟，`ods.track_stream` 的目录里什么都没有 —— 那是正常的，不是没写**。
把 checkpoint 间隔调大，"看起来没在写"的窗口就跟着变长，这是初学者最容易自己吓自己的地方。

### 水位线

```java
WatermarkStrategy.<TrackEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withTimestampAssigner((event, ts) -> event.getEventTime() != null
                ? event.getEventTime().atZone(EVENT_TIME_ZONE).toInstant().toEpochMilli()
                : ts)
```

`EVENT_TIME_ZONE` 钉死为 **UTC**：数据集里的时间是 UTC 墙钟值，按 Asia/Shanghai 解释会
让水位线整体偏 8 小时。5 秒的容忍度对应回放器"近似有序"的那个有界堆 —— 两边是商量好的。

---

## 反序列化：静默跳过是一把双刃剑

`TrackEventDeserializationSchema` 只做一件事，但做得很有讲究：

```java
try {
    return MAPPER.readValue(record.value(), TrackEvent.class);
} catch (Exception e) {
    return null; // skip malformed
}
```

- `FAIL_ON_UNKNOWN_PROPERTIES=false`：回放器先于作业升级、或数据集加列时，
  作业不该因为多一个字段就全量丢消息。
- 解析失败返回 `null`，后面的 `filter(event -> event != null && event.getEventType() != null)`
  会把它丢掉。**两条静默叠加在一起**，所以一旦时间格式两侧不一致（回放器没补 `T`/毫秒），
  症状就是"Kafka 在进、Flink 一条不出"—— 没有异常、没有告警。
  遇到这个症状，第一件事是**对着 Kafka 里的一条原始消息看 `event_time` 的形状**。

---

## id-mapping：`DimEnrichmentFunction`

事件里只有标识，没有属性。这个算子按顺序做三件事（顺序不能反）：

1. **身份归一**：`user_id` 为空且 `device_id` 非空 → 查 `dim:id_map`（rowkey = `device_id`），
   命中就把用户 id 写进 `user_id_mapped`。**不覆盖原 `user_id`** —— "这条是补回来的"
   必须留在数据里可审计，所以匿名标志在 DWD 层仍按原始 `user_id` 算。
2. **维表盖章**：用**有效 id**（`user_id`，为空时用 `user_id_mapped`）查 `dim:user`，
   把 5 个属性盖上去。
3. **补不回来的保持匿名**：不编造、不丢事件。

| HBase 位置 | 盖到事件的列 |
|---|---|
| `dim:id_map` 的 `cf:user_id` | `user_id_mapped`（补回来的身份，不覆盖 `user_id`） |
| `dim:user` 的 `cf:city` / `cf:gender` / `cf:price_level` / `cf:register_channel` | `user_city` / `user_gender` / `user_price_level` / `register_channel` |
| `dim:restaurant` 的 `cf:cuisine` | `restaurant_cuisine` |

`dim:id_map` 是 `id-map` stage 写的：每台设备取窗口内**最近一次**带 `user_id` 的会话。
所以它的覆盖率 = 上一次 `id-map` 跑过的窗口 —— 实时腿只能补回**批腿已经见过**的设备，
它不是纯流式 mapping。这个简化（以及"同一设备换人登录会被归到最近那个人"）要在课上讲清楚。

### 为什么是同步 Get，不是 `RichAsyncFunction`

单条 Get 是 rowkey 点查，正常 1ms 量级；回放器把整条链路压在每秒几千条，同步点查撑得住。
而异步版要自己管连接池、结果顺序、超时，Flink 1.13 的 async I/O 还要额外的
`AsyncWaitOperator` —— 教学场景下复杂度换来的吞吐收益看不见。**真到了点查成为瓶颈那天
再换**，而不是一开始就上最复杂的写法。

### 缓存：LRU + 负缓存 + 先查映射

维表是**静态**的（`IdMapBuildJob` / `DimToHBaseJob` 一次性灌完，作业运行期不再变），
所以缓存不需要 TTL —— 没有失效问题，只有"装不下"的问题：

```java
private static final int CACHE_MAX = 200_000;

// 带访问顺序的 LRU：get 会把条目挪到队尾，removeEldestEntry 从队首淘汰。
return new LinkedHashMap<String, Map<String, String>>(1024, 0.75f, true) {
    @Override
    protected boolean removeEldestEntry(Map.Entry<String, Map<String, String>> eldest) {
        return size() > CACHE_MAX;
    }
};
```

- **容量按 20 万条估**：一条 5 个短字符串约 200 字节，20 万条约 40 MB，TM 给的是 2G 进程
  内存，放得下。100 万用户里活跃的那些会被反复点到，命中率很高。
- **负缓存**（查不到也存一个占位值）：否则"这个 id 在维表里根本没有"会变成每条事件都去
  HBase 问一次 —— 那正是缓存最该挡住的情况。
- **匿名会话（约 15%）先查 `dim:id_map` 补回**，补回了就当作有 id 继续盖章；
  连映射都没有（批腿窗口里从没登录过的设备）才保持匿名。
- `dim:id_map` 有自己的 LRU 和负缓存（设备量是百万级，比用户里活跃的那部分更集中，
  命中率更高）；"设备在映射表里根本没有"同样存占位值，避免每条匿名事件都去问 HBase。

### 富化失败不能挂作业，但必须计数

```java
} catch (IOException e) {
    dimErrors.add(1L);
    if (dimErrors.getLocalValue() <= 10) {
        LOG.warn("HBase 点查失败 rowKey={} table={}（后续同类告警不再重复打印）", rowKey, table.getName(), e);
    }
    return null;
}
```

维表富化失败只是"少几个属性列"，事件本身还是要落 ODS 的。但**必须计数** —— 静默吞掉的
话，表现就是"`user_city` 全是 null"，却没有任何地方说为什么。八个累加器（两组）是排障入口：

| accumulator | 含义 | 读法 |
|---|---|---|
| `id_map_lookups` | 匿名事件里真的去 `dim:id_map` 查的次数 | 与 `id_map_cache_hits` 一起算命中率 |
| `id_map_cache_hits` | 映射缓存命中 | 稳态下应当远大于 `id_map_lookups` |
| `id_map_errors` | `dim:id_map` 点查失败 | **非 0 就要看日志** |
| `identity_mapped` | 补回成功的条数 | 为 0 ⇒ `id-map` 没跑过或窗口没覆盖这些设备 |
| `dim_lookups` | 真的去 HBase 查维表的次数 | 与 `dim_cache_hits` 一起算命中率 |
| `dim_cache_hits` | 维表缓存命中 | 稳态下应当远大于 `dim_lookups` |
| `dim_missing` | 维表里没这一行 | 持续增长说明维表灌得不全 |
| `dim_errors` | HBase 调用失败 | **非 0 就要看日志** |

**这个作业依赖 `id-map` 和 `dim-to-hbase` 都已经跑过**：`dim:*` 表不存在时每条事件都走空查 ——
不报错，只是 `user_id_mapped` 全空、富化列全是 `null`。抽查一条事件的 `user_id_mapped`
或 `user_city` 是不是有值，是确认这条腿正常最快的方法。维表的列在 HBase 里全部存成字符串
（`DimToHBaseJob` 统一 `cast("string")`），所以 `price_level` 进来还要 `parseInt` 转回 int。

---

## 四个出口

同一份富化后的 `DataStream<TrackEvent>` 被接了四次（MySQL 那个出口分 daily / hourly 两条流，
所以实际是五条 sink 链）。它们对形状的要求完全不同，逐一看。

### Sink 1 · Kafka `track-clean`

`FlinkKafkaProducer` + `TrackEventSerializationSchema`（就是 Jackson 写 JSON）。
它是"给下游消费者看的富化结果"，字段和落盘的 Parquet **一致** —— 富化列在
`DimEnrichmentFunction` 里就盖好了，`TrackEventToRowMapper` 只是原样带走，不额外加工。

### Sink 2 · Parquet → `ods.track_stream`

这是四个出口里坑最多的一个，`TrackEventEtlJob` 的注释里记了两处：

```java
StreamingFileSink<TrackEventRow> odsSink = StreamingFileSink
        .forBulkFormat(new Path(outputPath), ParquetAvroWriters.forReflectRecord(TrackEventRow.class))
        .withBucketAssigner(new DateTimeBucketAssigner<>("'dt='yyyy-MM-dd", EVENT_TIME_ZONE))
        .build();
```

**为什么是 `forReflectRecord(Class)` 而不是 `forGenericRecord(Schema)`。**
历史坑：`GenericRecord` 在 Flink 里没有 `TypeInformation`，会退化成 Kryo 序列化，作业一跑
就炸。`forReflectRecord` 走 Avro 的 `ReflectData` 从 POJO 生成 schema，而 `TrackEventRow`
是一个合格的 Flink POJO（public 类 + public 无参构造 + public 字段），类型信息正常推导。

**为什么 `TrackEventRow` 只有公开字段、没有 getter。** Parquet 的列名来自 Avro schema，
而 Avro 的 `ReflectData` 对**公开字段**直接用字段名（`event_id` 就是 `event_id`），
对 **bean 属性**却用推导出来的属性名（`getEventId` → `eventId`）。一旦加了 getter，列名就
变成 `eventId`，而 Hive DDL 里声明的是 `event_id` —— 大小写不同的两个名字，查询直接报
列不存在，**而且报错发生在很久以后的查询阶段，不是写入阶段**。别加 getter/setter。

同一个类里还有两个约定：

- 每个字段都标 `@Nullable`。Avro 1.9+ 的 `ReflectData` 对未标注的字段默认当作**非空**，
  而实际数据里这些列大量为空（补不回身份的匿名事件没有 `user_id`、一半事件没有 `referrer`）。
  漏标一个，写第一条 null 就 NPE 崩在 TM 上。
- `event_time` 是 **String**，不是 timestamp。Flink 落盘不经过 Hive 的类型系统，而 Spark
  读 Parquet 时**以文件 schema 为准**，会把 metastore 里声明的类型顶掉 —— 与其声明成
  TIMESTAMP 然后两边各说各话，不如老实声明成 STRING（`config/hive-ddl.sql` 里就是这么写的），
  两腿统一由 DWD 层显式 `cast` 成 timestamp。

**分桶**用 `DateTimeBucketAssigner("'dt='yyyy-MM-dd", UTC)`，直接产生 Hive 风格的
`dt=YYYY-MM-DD` 目录。但外表不会自动发现新分区：**写完分区目录要跑一次
`MSCK REPAIR TABLE ods.track_stream`**，否则 `WHERE dt='...'` 会安静地读到 0 行
（这一步在 [实验 5](./05-spark-dwd.md) 的 DWD 构建里自动做了）。

### Sink 3 · Redis 计数器

`RedisCounterSink` 用三种结构，各服务一个目的：

```java
String totalKey = "track:counter:total:" + dt;                  // INCR：当日事件总量
String typeKey  = "track:counter:" + counter.getEventType() + ":" + dt;
String onlineKey = "track:online:" + dt + hour;                 // PFADD：小时级在线设备

jedis.incr(totalKey);
jedis.zincrby(typeKey, 1, hour);                                 // ZSet：以小时为成员
if (counter.getDeviceId() != null) jedis.pfadd(onlineKey, counter.getDeviceId());
```

- **在线设备数用 HyperLogLog（`PFADD`）**：这是个**基数估计**，不存原始集合，
  固定 12 KB 就能估上亿的设备数。代价是结果有约 0.8% 的误差 —— 实时看板上"现在大概多少人
  在线"，不需要精确到个位（准确值由 ADS 用全量数据算）。
- **TTL 不是每次写都设**：`ensureExpiry` 用一个 LRU 记住"最近设过没"，24 小时内不重复
  `EXPIRE` —— 否则每条事件都是一次 `INCR` + 一次 `EXPIRE`，等于把写放大一倍。
  计数器 TTL 7 天、在线 HLL 24 小时，让 Redis 不会无限长。

### Sink 4 · MySQL 实时看板

```java
// daily：dt × event_name
statsStream.keyBy(s -> s.getDt() + "|" + s.getEventName())
        .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
        .process(new StatsWindowFunction())
        .addSink(new MysqlStatsSink(mysqlUrl, mysqlUser, mysqlPassword));
```

两张表的键分别是 `(dt, event_name)` 和 `(dt, hour_of_day, event_name)`，落库语句是
**累加不是覆盖**：

```sql
INSERT INTO t_rt_event_stats_daily (dt, event_name, cnt) VALUES (?, ?, ?)
ON DUPLICATE KEY UPDATE cnt = cnt + VALUES(cnt)
```

因为每个窗口的结果是"**这一窗新增了多少条**"，多窗累加才是当日总数；覆盖写的话后一窗会
把前一窗抹掉。代价是作业重启重放时会重复累加 —— 这是 at-least-once 下的已知代价，
实时看板接受它，因为**准数由批处理那侧给**（`ads_event_daily`，T+1）。两个数并存、
一个快而粗一个慢而准，正是这门课要对照的东西。

两处刻意的"不"：

- **不做去重用户数（uv）**。窗口内去重要把整个窗口的 `user_id` 装进状态，而实时看板要的是
  "事件量在动"；uv 由 ADS 批处理用全量数据算 —— 那才是能对上账的口径。两处都算、口径不同，
  只会让人不知道该信哪个。
- **sink 失败不带崩作业**。`MysqlStatsSink.invoke` 里 flush 失败只记 error、丢这一批、
  重连，然后继续跑。理由写在注释里：a sink exception otherwise triggers a full-pipeline
  failover restart —— 为了几张实时看板的数字，把整条实时腿重启，不划算。死锁（`40001` /
  `1213`）还会先重试 3 次。

### 为什么是**处理时间**窗口，不是事件时间

这是这个作业里唯一一处"明知事件时间更正确、还是选了处理时间"的地方，理由值得完整读一遍
（`TrackEventEtlJob` 的注释）：

`timeWindow(Time.minutes(5))` 走的是 `TumblingEventTimeWindows` + `EventTimeTrigger`，
**只有水位线越过窗口末尾才关窗**。而源端 `parallelism=1`，16 个 Kafka 分区在同一个 source
subtask 里合成一条水位线（取各分区最小值）—— **只要有一个分区空闲或落后，这条水位线就永久
停在该分区最后一条事件的时间**。实测碰到过：8 小时读了 26 万条事件、水位线一动不动、
两张统计表 0 写入，而 Parquet sink 按 checkpoint 滚动照旧落盘，于是
"`ods.track_stream` 看着在长、看板却停在批回填的最后一小时"。

换成 `TumblingProcessingTimeWindows` 之后由 `ProcessingTimeTrigger` **按墙钟**触发，
不受水位线影响。这两张表服务的是"现在正在发生什么"，本来就该按墙钟出数；行的 `dt` / `hour`
仍由 `TrackStatsAggregator` 从事件自身取，所以"哪一天哪一小时"还是准的，只是"什么时候出数"
变成了处理时刻。

> `TrackStatsAggregator` 里有一条容易忽略的守卫：`event_time` 为空的事件**不进实时统计**。
> 目标列 `dt` 是 `DATE NOT NULL`，没有时间就无法决定它属于哪一天 —— 编一个 `"unknown"`
> 过去，要么被 MySQL 在严格模式下判为非法日期把 sink 打挂，要么被静默丢弃，两种都比
> "这条不计数"更难排查。

---

## 部署形态：常驻 session 集群 + 一次性提交

Flink 本身是**常驻的**（`deploy/k8s/infra/flink-deploy.yaml`：`flink-jobmanager` +
`flink-taskmanager` 两个 Deployment），作业只是"往已跑的集群提交"，属于一次性动作，
所以用 `Job` 描述、`kubectl apply -f` 触发：

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
```

那个 Job 的容器里就一条命令（`deploy/k8s/flink/flink-track-etl.yaml`）：

```text
/opt/flink/bin/flink run -d -m flink-jobmanager:8081 \
  -c com.db.course.flink.TrackEventEtlJob -p 1 \
  /app/job.jar --bootstrap-servers kafka-svc:9092 --topic track-raw …
```

三处细节：

- **`-d`（detached）**：我们的 ETL 是无界流作业。`flink run` 不加 `-d` 时客户端会一直挂着
  等作业结束，Job pod 就永远不会 `Completed`。
- **`-p 1`（并行度 1）**：与其它中间件一样收敛为单实例，池子只有 1 个 TM、4 个 slot。
- **jar 从 S3 取**（`initContainer` 用 `hadoop fs -copyToLocal` 拉
  `s3a://db-course/jars/db-course-flink-1.0.0.jar`），因为 CI 把 jar 传到那里的；
  另一个 initContainer 先建好 `track-clean` topic（broker 没开自动建）。

**为什么不上 Flink Operator**：集群里那个 operator 的 validation webhook 只接受
`flinkVersion >= v1_15`（逐版本 `kubectl --dry-run=server` 验证过），而我们的作业栈是
**1.13.6**（`StreamingFileSink` + `flink-connector-kafka-1.13`）。上 Operator 就得升到
1.15+，`StreamingFileSink` 已被移除、connector 要换 artifact，工作量翻倍。
所以保持原生 Deployment，S3 插件用 `initContainer` 在 JVM 启动前注入。
（用 `initContainer` 而不是 sidecar：插件目录必须在 JVM 启动前就绪，sidecar 会与 Flink
启动竞争，JVM 可能扫不到插件。）

---

## 怎么验证

### 1. 作业在 RUNNING，并且是"那一个"作业

```bash
kubectl exec -n advisor-bbt deploy/flink-jobmanager -c jobmanager -- \
  curl -s http://localhost:8081/jobs/overview
```

返回里应当有一个 `"name":"Track Event ETL Job (Flink 1.13)"`、`"state":"RUNNING"`。
记下它的 `jid`，下一步要用。

### 2. 富化到底是真好还是假好 —— 看 accumulator

```bash
# 把上一步的 jid 填进去
kubectl exec -n advisor-bbt deploy/flink-jobmanager -c jobmanager -- \
  curl -s http://localhost:8081/jobs/<jid>/accumulators
```

看两组共八个名字。身份归一组：`id_map_lookups` / `id_map_cache_hits` / `id_map_errors` /
`identity_mapped` —— `identity_mapped` 从 0 开始涨，说明匿名事件在被补回；始终为 0 则是
`id-map` 没跑或窗口没覆盖。维表盖章组：`dim_lookups` / `dim_cache_hits` / `dim_missing` /
`dim_errors` —— 两个 `*_errors` 都必须是 0；`dim_cache_hits` 应当很快超过 `dim_lookups`
（暖起来之后）；`dim_missing` 若持续增长，说明 `dim-to-hbase` 灌得不全，去补维表。

### 3. Redis：计数确实在动

```bash
kubectl exec -n advisor-bbt redis-0 -- redis-cli keys 'track:counter:*'
kubectl exec -n advisor-bbt redis-0 -- redis-cli zrange track:counter:page_view:20261125 0 -1 withscores
```

第二条件出来的是"这一天的 `page_view` 按小时分布"—— ZSet 的成员是小时，分数是条数。

### 4. MySQL：实时看板表在长

```bash
kubectl exec -n advisor-bbt mysql-0 -c mysql -- \
  mysql -uroot -proot db_course_analytics -e \
  "select dt, event_name, cnt from t_rt_event_stats_daily order by cnt desc limit 10"
```

按 5 分钟一窗累加，所以同一个 `(dt, event_name)` 的 `cnt` 会**一路变大**。
对比 `ads_event_daily`（次日由批处理写的准数）—— 两个数不一样是正常的，
一个快而粗、一个慢而准。

### 5. 落盘的 Parquet：注意它只在 checkpoint 时才可见

```bash
# 直接列一下 ODS 前缀下有没有新的 dt= 目录（用任意一个挂了 S3 配置的 pod）
# 命令模板见 docs/deployment/connection-strings.md 第 7 节
```

`ods.track_stream` 是**外表**，新分区要 `MSCK REPAIR TABLE` 之后 metastore 才认得。
不 repair 的症状是"实时腿明明在跑、DWD 里就是没有"——两处单独看都正常，极难查。
DWD 作业已经替你做这件事了（见 [实验 5](./05-spark-dwd.md)），所以想看分区，
最快的办法是先跑一次 `dwd-build`，再查 metastore。

---

## 观察与思考

1. `dim_errors` 不为 0 而作业照常在跑 —— 这个设计对不对？如果 HBase 整体挂了 10 分钟，
   这 10 分钟的事件会变成什么样？下游还分得出这批事件"没富化上"吗？
2. `forBoundedOutOfOrderness(5 秒)` 与回放器的 `--buffer 200000` 是什么关系？
   如果 `--buffer` 调到 0（不缓冲），Flink 侧应该改哪个参数？
3. Parquet sink 用 bulk format，文件只在 checkpoint 完成时可见。把 checkpoint 间隔从
   120s 改成 600s，会带来什么后果？（提示：除了"长时间看不到文件"，还有失败时丢多少数据）
4. 事件时间窗口在源端 `parallelism=1` 时会冻住水位线 —— 那么把并行度提到 16 就没事了吗？
   （提示：水位线是按分区取的，进步的条件是什么）
5. 如果要把实时看板换成"去重用户数"，这个作业需要多存什么状态？代价是什么？
   为什么最后决定交给 ADS 批处理去算？

下一步 → [实验 4 ODS 装载](./04-spark-ods.md)。
