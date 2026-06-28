# 实验 4: 批处理管道（Spark 人群计算）

> 实验 4 的核心：在 Spark 批处理层填两段**人群/标签计算代码**，跑出当天的人群包和用户标签，并体会"为什么选 HBase 而非 MySQL 存人群包"。

---

## 1. 实验目标 + 观察点

**实验目标**

- 看懂 `TagExtractionJob`（ODS+维表 → DWS 标签宽表）和 `CrowdComputeJob`（DWS → 38 种人群包）这条批处理主链路。
- 亲手填**两处 TODO**：① 一个 `CrowdDef` 的判定逻辑；② 一个 RFM `rfm_segment` 字段的计算分支。
- 在 DolphinScheduler 上运行 `tag-extraction` / `crowd-compute` workflow，观察产出。

**观察点（边做边记）**

1. 38 种人群包里，哪些人群命中人数最多？哪类最少？
2. `CrowdComputeJob` 写 HBase 用的是 Put 还是 BulkLoad？
3. HBase 人群包 `crowd:<id>_packet` 的 RowKey 为什么把 `crowd_id` 和 `user_id` 都反转？
4. 同一份人群包（如 `crowd_dinner_spicy_<dt>_<hex>`）在 HBase 和 Hive ADS 里条数对得上吗？

---

## 2. 背景与 I/O

整条数据流是 Lambda 架构的批处理部分：Kafka/MySQL 经 `KafkaToOdsJob`/`MySQLToOdsJob` 落到 Hive ODS，再由本实验两个作业算出标签和人群包。完整架构与各阶段数据形态见 [架构 · 数据流](../architecture/data-flow.md)，本篇只关注这一段：

```
Hive ODS                       Spark 批                    落库
─────────────────         ─────────────────────         ─────────────────────
ods_track_event   ─┐
ods.t_restaurant   ├─→  TagExtractionJob   ─→  dws.dws_user_tag   (标签宽表)
ods.t_menu_item    │        (12 步变换)              │
ods.t_order        │                                ├─→  ads.ads_crowd_packet (Hive ADS)
                   │                                │
                   └─→  CrowdComputeJob    ─────────┼─→  crowd:<id>_packet    (HBase Put)
                          (38 种 CrowdDef)          │
                                                    └─→  t_crowd_meta          (MySQL)
```

**I/O 速查表**

| 作业 | 输入 | 输出 |
|------|------|------|
| `TagExtractionJob` | `ods.ods_track_event` + `ods.t_restaurant` + `ods.t_menu_item` + `ods.t_order` | `dws.dws_user_tag`（ORC，分区 `dt`） |
| `CrowdComputeJob`  | `dws.dws_user_tag` | Hive `ads.ads_crowd_packet` + HBase `crowd:<id>_packet` + MySQL `t_crowd_meta` |

**Hive 表清单**（`config/hive-ddl.sql`，共 6 张）：`ods_track_event`（PARQUET）、`dwd_track_event` / `dwd_user_behavior`（ORC）、`dws_user_tag`（ORC，含 RFM/lifecycle/funnel/graph 字段）、`ads_crowd_packet` / `ads_als_rec`（ORC）。本实验直接相关的是 `dws_user_tag` 与 `ads_crowd_packet`。

> 📝 **Hive 库名约定（重要，容易看懵）**：本实验文档里出现的 `dws.dws_user_tag` / `ads.ads_crowd_packet` 等写法，**`dws` / `ads` 实际是 DolphinScheduler 运行时按学生 ID 拼出来的库名**：DS 把 Hive 库设为 `<id>_dws`（DWS 宽表）和 `<id>_ads`（ADS 人群包），ODS 同理是 `<id>_ods`（见 `scripts/dolphinscheduler-orchestrate.py` 的 `get_hive_db_dws/ads/ods`）。换句话说：
> - 文档/骨架里写的 `dws.dws_user_tag` → 实际跑在 `<id>_dws.dws_user_tag`
> - 文档/骨架里写的 `ads.ads_crowd_packet` → 实际跑在 `<id>_ads.ads_crowd_packet`
> - 文档/骨架里写的 `ods.ods_track_event` → 实际跑在 `<id>_ods.ods_track_event`
>
> 后面所有 SQL 看到 `dws.` / `ads.` / `ods.` 前缀都按这个规则脑内补学号。`spark-sql`/`beeline` 里直接敲的话要带完整库名（`<id>_dws.dws_user_tag`），否则会报"数据库不存在"。

---

## 3. 你的代码任务

源码：`db-course-spark/src/main/scala/com/db/course/spark/TagExtractionJob.scala`、`CrowdComputeJob.scala`。

下面是从真实源码摘出的两段骨架，**把 `// TODO: 你来填` 的部分补完整**。骨架与线上 jar 完全一致（38 人群类型、Put 写入、RowKey 反转公式都来自源码）。

### 3.1 任务一：补一个 `CrowdDef`（CrowdComputeJob）

`CrowdComputeJob` 把每个业务人群定义成一个 `CrowdDef(name, category, description, filterExpr)`，其中 `filterExpr` 是一段作用于 `dws_user_tag` 列的 **Spark SQL 布尔表达式**。源码里已经定义了 38 个，下面挑 3 个典型位置让你补全。

```scala
// CrowdComputeJob.scala —— Step 2: Define crowd definitions (共 38 种)
val crowds = Seq(
  CrowdDef("晚餐辣味偏好人群", "dinner_spicy",
    "活跃餐段为晚餐且口味含辣的偏好辣味的用户",
    "active_meal LIKE '%dinner%' AND taste_tags LIKE '%辣%'"),

  CrowdDef("火锅爱好者人群", "cuisine_hotpot",
    "菜系偏好含火锅的用户",
    // TODO: 你来填 —— 参考上一行：cuisine_tags 列里 LIKE 命中"火锅"两个字
    "TODO 替换我"),

  CrowdDef("RFM冠军用户", "rfm_champions",
    "RFM三维度均>=4的高价值高忠诚用户",
    // TODO: 你来填 —— rfm_segment 字段等于 'champions'
    "TODO 替换我"),

  // ... 其余 35 种省略，源码里都有
)
```

**判定要点**：`filterExpr` 写的是 `dws_user_tag` 列名上的 Spark SQL，常见列名有 `active_meal` / `taste_tags` / `cuisine_tags` / `meal_scene` / `price_level` / `total_orders_30d` / `order_freq` / `rfm_segment` / `lifecycle_stage` / `overall_conversion_rate` / `temporal_pattern` / `graph_segment` / `city`。

### 3.2 任务二：补 RFM 分段的一个分支（TagExtractionJob）

`TagExtractionJob.extractRFM` 用 `r_score/f_score/m_score`（都是 1-5 的整数档位）把每个用户映射到 8 个 `rfm_segment` 之一。源码骨架：

```scala
// TagExtractionJob.scala —— extractRFM 末尾的 rfm_segment 计算
val rfmScored = userRFM
  .withColumn("r_score", /* 三档日期分桶 */ )
  .withColumn("f_score", /* 频次分桶 */ )
  .withColumn("m_score", /* 金额分桶 */ )
  .withColumn("rfm_segment",
    when($"r_score" >= 4 && $"f_score" >= 4 && $"m_score" >= 4, lit("champions"))
      // TODO: 你来填 —— "loyal": r/f/m 三项均 >= 3
      .when(/* TODO 替换我 */ , lit("loyal"))
      .when($"r_score" >= 4 && $"f_score" <= 2, lit("new_promising"))
      .when($"r_score" >= 3 && $"f_score" >= 3, lit("potential_loyal"))
      .when($"r_score" <= 2 && $"f_score" >= 3, lit("at_risk"))
      .when($"r_score" <= 2 && $"f_score" <= 2 && $"m_score" >= 3, lit("cant_lose"))
      .when($"r_score" <= 2 && $"f_score" <= 2, lit("lost"))
      .otherwise(lit("average"))
  )
```

**判定要点**：分支顺序很重要——按源码顺序从上到下匹配，第一个命中即返回。补 `loyal` 时要避免和已有的 `champions` / `potential_loyal` 冲突。

> 🤔 **思考提示（源码真实逻辑冗余，先想清楚再动手）**：源码里 `loyal`（`r,f,m` 三项均 ≥ 3）这条分支**排在 `potential_loyal`（`r,f` 均 ≥ 3）之前**。问题是：一个用户如果 `r,f,m` 都 ≥ 3，会先被 `loyal` 命中返回；那什么样的用户才会走到 `potential_loyal`？答案是——**几乎没有**（要同时满足 `r,f ≥ 3` 但 `m < 3`，且不被前面几条拦下）。也就是说，真实源码里 `potential_loyal` 这个分支**几乎不可达**，是一处真实的逻辑冗余。
>
> 做实验时你可以：① 按源码原样补（接受冗余，对照跑出来 `potential_loyal` 人数几乎为 0）；或者 ② 思考一下"loyal 应该放在哪、potential_loyal 的真实意图是什么"，自己写一版更合理的顺序，并在笔记里记录你改了什么、为什么。两条路都能拿满分，重点是**看懂分支顺序的语义**。

### 3.3 不需要你写但要知道的部分

为了让"运行后看得到正确结果"，下面这些源码段你**只读不写**，但跑之前要知道它们在做什么：

**RowKey 拼接**（`CrowdComputeJob.buildRowKey`）——`crowd_id` 和 `user_id` 都做字节反转，中间用 `0x00` 分隔：

```scala
private val ROW_KEY_SEP: Byte = 0x00
private def buildRowKey(crowdId: String, userId: String): Array[Byte] = {
  val reversedCrowd = Bytes.toBytes(crowdId).reverse
  val reversedUser  = Bytes.toBytes(userId).reverse
  val rowKey = new Array[Byte](reversedCrowd.length + 1 + reversedUser.length)
  System.arraycopy(reversedCrowd, 0, rowKey, 0, reversedCrowd.length)
  rowKey(reversedCrowd.length) = ROW_KEY_SEP            // 注意：是 0x00，不是 \x01
  System.arraycopy(reversedUser, 0, rowKey, reversedCrowd.length + 1, reversedUser.length)
  rowKey
}
// 即 RowKey = reversed(crowd_id) + 0x00 + reversed(user_id)
```

**HBase 写入路径**（`CrowdComputeJob.writeToHBaseBulkLoad` → 实际降级 `writeToHBase`）——driver `collect()` 后逐行 `table.put`：

```scala
private def writeToHBaseBulkLoad(...): Unit = {
  println(s"[CrowdComputeJob] Using simple Put-based HBase write instead of BulkLoad")
  writeToHBase(spark, results, hbaseConf, hbaseNsTable, dt)   // 真正的写入路径
}
// writeToHBase 内部：allCrowds.collect().foreach(row => table.put(new Put(buildRowKey(...))))
```

> **注**：`writeToHBaseBulkLoad` 这个名字是历史遗留——它**实际打印降级日志后调用 Put**，BulkLoad 是已弃用的死代码。教学讨论点见 §5。

---

## 4. 运行与验证

> 你的环境已预部署，jar 由 CI 自动打包并上传到 DolphinScheduler。**不要手工 spark-submit、不要本地打 jar、不要部署任何东西**——直接在 DS UI 上跑 workflow。

### 4.1 在 DS 运行 Spark workflow

1. 登录 DolphinScheduler：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，进入你的 project `db-course-<id>`。
2. 找到 `tag-extraction` workflow，点 **运行**（cron 是每日 `02:30`；想跑历史日期补数在参数里改 `dt`）。
3. 等 `tag-extraction` 跑完后，运行 `crowd-compute` workflow（cron `03:00`）。
4. 在 workflow 的"任务实例"页看日志，应能看到 `[CrowdComputeJob] Defined 38 crowd types` 与每个 crowd 的人数行（`[CrowdComputeJob] crowd_xxx_<dt>_<hex>: N users`）。

> `tag-extraction` 必须先于 `crowd-compute` 跑——`CrowdComputeJob` 从 `dws.dws_user_tag` 读标签宽表，没有 DWS 数据人群计算会直接 abort。

### 4.2 验证产出

**① HBase 人群包**（在公用层 HBase 上，学生表命名 `crowd:<id>_packet`）：

```bash
# 进 HBase shell
kubectl -n bigdata-infra-mxk exec -it deploy/hbase -- hbase shell -n

# 看自己命名空间下的表是否存在
hbase:001:0> list '^crowd:.*_packet$'

# 按 RowKey 前缀 scan：crowd_id 已反转，前缀就是 reversed(crowd_id)
# 例如 crowd_dinner_spicy_20260625_a3f2 反转后前缀约是 2f3a_52602060_ycips_rennid_dnuorc
hbase:002:0> scan 'crowd:<id>_packet', { STARTROW => '<reversed_crowd_id>', LIMIT => 10 }

# 全表行数（数据量大时会很慢，教学数据量可接受）
hbase:003:0> count 'crowd:<id>_packet'
```

**② Hive ADS 人群包宽表**（核对与 HBase 条数是否一致）：

```bash
kubectl -n bigdata-infra-mxk exec deploy/spark-history -- spark-sql -e \
  "SELECT crowd_id, COUNT(*) AS cnt
   FROM ads.ads_crowd_packet
   WHERE dt='<dt>' GROUP BY crowd_id
   ORDER BY cnt DESC LIMIT 10;"
```

**③ DWS 标签宽表**（验证你填的 RFM 分段生效）：

```bash
kubectl -n bigdata-infra-mxk exec deploy/spark-history -- spark-sql -e \
  "SELECT rfm_segment, COUNT(*) AS cnt
   FROM dws.dws_user_tag
   WHERE dt='<dt>' GROUP BY rfm_segment ORDER BY cnt DESC;"
```

**④ MySQL 元数据**（`t_crowd_meta`，记录每条人群包的元信息）：

```bash
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot "db_course_crowd_<id>" -e \
  "SELECT crowd_id, name, user_count, storage_type
   FROM t_crowd_meta ORDER BY gen_time DESC LIMIT 10;"
```

四个数据源看到的同一条 `crowd_id` 条数应该一致（HBase = Hive ADS 行数；MySQL `t_crowd_meta.user_count` 记录的是同一数字）。

---

## 5. 观察与思考

**批处理产物清单**

- `dws.dws_user_tag`（用户标签宽表）：每个 `user_id` 一行，含菜系/口味/餐时偏好、RFM 分数与分段、生命周期、漏斗转化率、时段偏好、（可选）图增强字段。
- `ads.ads_crowd_packet`（Hive ADS）：每个 `(crowd_id, user_id)` 一行，38 种人群 × 命中用户数。
- `crowd:<id>_packet`（HBase）：与 ADS 同样的数据，但用 RowKey 分布式存储。
- `t_crowd_meta`（MySQL）：38 条人群包元数据（name / description / user_count / expire_time / freshness_score）。

**思考题**

1. **为什么 `CrowdComputeJob` 用 Put 而不是 BulkLoad？**
   源码注释和降级日志已经给了答案：BulkLoad 需要先生成 HFile 再 `bulkLoadHFiles()` 挂载，代码复杂度高且和 Spark 的序列化有兼容问题；教学数据量（百万级）Put 完全够用。但如果是工业级亿级数据呢？思考一下 Put 的瓶颈在哪里（WAL、RegionServer 写入压力、driver `collect` 内存）。

2. **RowKey 为什么要双向反转？**
   `reversed(crowd_id)` 在前 → 同一个人群包的所有用户在 HBase 上物理连续（前缀扫描高效）；`reversed(user_id)` 在后 → 同一人群包内用户均匀散布到不同 Region，避免热点。

3. **38 种人群类型够用吗？**
   看 `CrowdComputeJob.scala` 的 `crowdDefs` 全表（按业务维度大致 8 类：菜系/口味/餐时偏好、RFM 分段、生命周期、漏斗转化、时段、图增强、地理、组合——注意这里的"8 类"是文档归纳的业务口径，源码 `category` 字段是每个人群各自一个短代码如 `dinner_spicy` / `rfm_champions`，**未必与这 8 类 1:1 对应**，所以别去硬数"是不是正好 15 种餐时"）。思考：为什么要把 RFM 和生命周期拆成两套（一份是连续分数，一份是离散分段）？

4. **同样的 `crowd_id`，Hive ADS 和 HBase 哪个查询更快？**
   这正是下一个实验要回答的问题。HBase 是为按 RowKey 随机读优化的 KV 存储；Hive ADS 是 OLAP 扫描型存储——它们的查询路径完全不同。

---

## 下一步

本实验产出的 HBase `crowd:<id>_packet` 与 Hive ADS 数据，会在 **实验 5（数据库对比）** 里被四种不同后端（HBase / MySQL / Neo4j / Mongo）的 `CrowdQueryService` 反复读出来做查询性能对比。带着本实验的 RowKey 设计去那边，就能解释为什么 HBase 后端比 MySQL `LIMIT/OFFSET` 快几十倍。
