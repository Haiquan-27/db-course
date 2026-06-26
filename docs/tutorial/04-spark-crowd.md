# 教程 4: Spark 人群计算 — 标签提取与人群包生成

> 目标: 理解 Spark 从 Hive 读取数据、提取用户标签、计算人群包、并通过 BulkLoad 写入 HBase 的完整流程。

---

## 1. 批处理流水线

DolphinScheduler 上部署了 **10 个独立 Workflow**，每个可单独触发/重跑，按 cron 时间串行执行：

```
DolphinScheduler 独立 Workflows (YARN @ 10.100.1.114:8032, HDFS @ 10.100.1.114:9000)

  02:00  kafka-to-ods        KafkaToOdsJob on YARN (2 exec / 4g)
           │                  消费 Kafka track-raw → 写入 Hive ODS
           ▼
  02:30  tag-extraction      TagExtractionJob on YARN (2 exec / 4g)
           │                  从 ODS 提取用户标签 → 写入 DWS
           ▼
         ┌─────────────────────────────────────────┐
  03:00  │ crowd-compute      CrowdComputeJob on YARN (4 exec / 6g)
         │                    用户标签交并差 → Hive ADS + HBase + MySQL
         │
         │ neo4j-graph-build  GraphBuildJob (本地 java -jar)
         │                    从 MySQL 构建 Neo4j 用户-餐厅图谱
         └────────────┬────────────────────────────┘
                      ▼
         ┌─────────────────────────────────────────┐
  04:00  │ als-rec            ALSRecJob on YARN (4 exec / 8g)  [NEW]
         │                    隐式反馈 ALS → Top-N 推荐 → Hive ADS + HBase
         │
         │ crowd-expand       CrowdExpandProcedure (本地 java -jar)
         │                    Neo4j 图遍历扩展相似用户 → HBase
         └────────────┬────────────────────────────┘
                      ▼
  04:30  redis-cache-warm     Crowd API cache warmup  [NEW]
                              预热最近人群包到 Redis

  手动触发:
    init-hive-tables     Hive DDL 建库建表
    flink-streaming-etl  部署 Flink 流式 ETL Job
    data-generator       生成测试数据
```

---

## 2. TagExtractionJob — 用户标签提取

### 2.1 什么是标签

标签是描述用户特征的关键词，例如:
- **菜系偏好**: 火锅:0.8, 川菜:0.6, 日料:0.3 (权重归一化)
- **口味偏好**: 辣:0.9, 甜:0.2, 清淡:0.4
- **活跃餐段**: dinner, lunch (根据事件时间分布)
- **价格等级**: 1~5 (根据下单均价)
- **消费频次**: high / medium / low / churn
- **就餐场景**: family, business (根据浏览的餐厅类型)
- **设备信息**: mobile / ios

### 2.2 Spark 实现

```scala
// TagExtractionJob.scala
object TagExtractionJob {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("TagExtraction")
      .enableHiveSupport()
      .getOrCreate()

    val dt = args.filter(_.startsWith("--dt=")).map(_.split("=")(1)).head

    // 1. 从 ODS 读取当日埋点数据
    val odsDF = spark.sql(s"""
      SELECT device_id, user_id, event_type, restaurant_id,
             city, duration_ms, extra_data, event_time
      FROM ods_track_event
      WHERE dt = '$dt'
    """)

    // 2. 计算用户标签
    // 2.1 菜系偏好: 统计各菜系浏览/下单次数
    val cuisinePrefs = odsDF.groupBy("device_id", "user_id")
      .agg(collect_list("restaurant_id").as("restaurants"))
      // JOIN 餐厅表获取菜系 → 归一化权重

    // 2.2 口味偏好: 从浏览的菜品 taste_tags 中关联
    val tastePrefs = odsDF.filter("event_type IN ('view_menu','order')")
      .groupBy("device_id")
      .agg(collect_list("restaurant_id").as("restaurants"))
      // 关联菜品 taste_tags → 统计口味频率 → 归一化

    // 2.3 活跃餐段: 按事件时间分布
    val activeMeal = odsDF.groupBy("device_id")
      .agg(collect_list("hour").as("hours"))
      // 统计各时段事件量 → 取 Top 2 时段

    // 2.4 价格等级: 从订单金额计算
    val priceLevel = odsDF.filter("event_type = 'order'")
      .groupBy("device_id")
      .agg(avg("amount").as("avg_order_value"))
      // → 映射到 1-5 等级

    // 3. 写入 DWS 层标签宽表
    val dwsDF = cuisinePrefs.join(tastePrefs, "device_id")
      .join(activeMeal, "device_id")
      .join(priceLevel, "device_id")
      .select("device_id", "user_id", "city",
        "cuisine_tags", "taste_tags",
        "active_meal", "price_level", "order_freq",
        "device_type", "os_type")

    dwsDF.write
      .mode("overwrite")
      .format("orc")
      .insertInto("dws_user_tag")
  }
}
```

### 2.3 标签权重归一化

```
原始统计:  火锅=45次, 川菜=30次, 日料=15次, 粤菜=10次
              ↓
Softmax 归一化 (温度系数 T=0.8):
  火锅 = exp(45/0.8) / (exp(45/0.8) + exp(30/0.8) + exp(15/0.8) + exp(10/0.8))
       = 0.52
  川菜 = 0.28
  日料 = 0.13
  粤菜 = 0.07
              ↓
最终标签: "火锅:0.52,川菜:0.28,日料:0.13,粤菜:0.07"
```

---

## 3. CrowdComputeJob — 人群包计算

### 3.1 15 种人群包类型

| 编号 | 人群包名称 | 定义逻辑 | 标签条件 |
|------|----------|---------|---------|
| 1 | 早餐偏好人群 | active_meal 包含 breakfast | meal 标签 |
| 2 | 午餐偏好人群 | active_meal 包含 lunch | meal 标签 |
| 3 | 晚餐偏好人群 | active_meal 包含 dinner | meal 标签 |
| 4 | 夜宵偏好人群 | active_meal 包含 latenight | meal 标签 |
| 5 | 辣味偏好人群 | taste_tags 含 "辣" 权重 > 0.5 | taste 标签 |
| 6 | 甜味偏好人群 | taste_tags 含 "甜" 权重 > 0.5 | taste 标签 |
| 7 | 清淡偏好人群 | taste_tags 含 "清淡" 权重 > 0.5 | taste 标签 |
| 8 | 火锅爱好者 | cuisine_tags 中火锅权重 > 0.3 | cuisine 标签 |
| 9 | 川菜爱好者 | cuisine_tags 中川菜权重 > 0.3 | cuisine 标签 |
| 10 | 家庭聚餐人群 | meal_scene 包含 family | scene 标签 |
| 11 | 商务宴请人群 | meal_scene 包含 business | scene 标签 |
| 12 | 高消费人群 | price_level >= 4 | price 标签 |
| 13 | 高活跃人群 | order_freq = 'high' | freq 标签 |
| 14 | 流失预警人群 | order_freq = 'churn' | freq 标签 |
| 15 | 潜在VIP人群 | 高消费 + 高活跃 + 多菜系(并集) | 组合标签 |

### 3.2 人群计算: 集合操作

```
用户标签层:
  ┌─────────────────────────────────────┐
  │  dws_user_tag                        │
  │  user_id | cuisine_tags | taste_tags │ ...
  │  ─────────────────────────────────── │
  │  u_001   | 火锅:0.6,... |  辣:0.8    │
  │  u_002   | 粤菜:0.7,... |  甜:0.6    │
  │  u_003   | 川菜:0.5,... |  辣:0.7    │
  │  ...                                 │
  └─────────────────────────────────────┘

人群包计算:
  crowd_dinner_spicy = {用户 | active_meal包含dinner}
                       ∩ {用户 | taste_tags包含辣权重>0.5}

  crowd_potential_vip = {用户 | price_level>=4}
                        ∩ {用户 | order_freq='high'}
                        ∩ {用户 | 多菜系权重分散}

  流失预警 = {用户 | 30天订单数=0且30天内有浏览行为}
```

### 3.3 Spark 实现

```scala
// CrowdComputeJob.scala
object CrowdComputeJob {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("CrowdCompute")
      .enableHiveSupport()
      .getOrCreate()

    val dt = args.filter(_.startsWith("--dt=")).map(_.split("=")(1)).head
    val hbaseTable = args.filter(_.startsWith("--hbase-table="))
      .map(_.split("=")(1)).head

    // 1. 读取 DWS 用户标签
    val userDF = spark.sql(s"""
      SELECT device_id, user_id, cuisine_tags, taste_tags,
             active_meal, price_level, order_freq, meal_scene
      FROM dws_user_tag WHERE dt = '$dt'
    """)

    // 2. 定义 15 种人群包的 UDF
    val crowdDefs = Seq(
      ("crowd_dinner",      (r: Row) => r.getString("active_meal").contains("dinner")),
      ("crowd_spicy",       (r: Row) => extractWeight(r.getString("taste_tags"), "辣") > 0.5),
      ("crowd_dinner_spicy",(r: Row) =>
           r.getString("active_meal").contains("dinner") &&
           extractWeight(r.getString("taste_tags"), "辣") > 0.5),
      // ... 更多人群包定义
    )

    // 3. 对每一种人群包, 过滤符合条件的用户
    for ((crowdId, condition) <- crowdDefs) {
      val matchedUsers = userDF.filter(r => condition(r))
        .select("user_id", "device_id")
        .withColumn("crowd_id", lit(crowdId + s"_${dt}_${hash(crowdId)}"))
        .withColumn("add_time", lit(java.time.Instant.now().toString))

      // 4. BulkLoad 写入 HBase
      bulkLoadToHBase(matchedUsers, hbaseTable, crowdId)
    }
  }
}
```

### 3.4 HBase BulkLoad 写入

```scala
def bulkLoadToHBase(df: DataFrame, tableName: String, crowdId: String): Unit = {
  // RowKey: crowd_id_rev(倒序) + user_id
  // 便于按 crowd_id 前缀范围扫描

  val hbaseDF = df.select(
    concat(
      lit(invert(crowdId)),  // crowd_id 反转
      lit("_"),
      col("user_id")
    ).alias("rowkey"),
    col("device_id"),
    col("user_id"),
    col("crowd_id"),
    col("add_time")
  )

  // HBase 列族映射
  val columnFamily = "cf"
  val hbaseConf = HBaseConfiguration.create()
  hbaseConf.set(TableOutputFormat.OUTPUT_TABLE, tableName)

  // 生成 HFile → 直接 BulkLoad 到 HBase RegionServer
  hbaseDF.write
    .format("org.apache.hadoop.hbase.spark")
    .option("hbase.columns.mapping",
      s"rowkey string, $columnFamily:device_id string, " +
      s"$columnFamily:user_id string, $columnFamily:tags string, " +
      s"$columnFamily:add_time string")
    .option("hbase.table.name", tableName)
    .option("hbase.spark.use.hbasecontext", "false")
    .mode(SaveMode.Append)
    .save()
}
```

**BulkLoad vs 逐条写入**:

| 方式 | 原理 | 适用场景 | 写入 1000 万行耗时 |
|------|------|---------|------------------|
| 逐条 Put | 每条数据调用 HBase API put() | 实时写入 | ~30 分钟 |
| BulkLoad | 生成 HFile → 直接加载到 HDFS | 批量导入 | ~2 分钟 (15x 更快) |

---

## 4. 提交 Spark 作业

### 4.1 方式一: spark-submit (YARN Cluster 模式)

Spark 作业提交到 Serverless YARN 集群 `10.100.1.114:8032`，HDFS 指向 `hdfs://10.100.1.114:9000`。

**前置**: DS worker 节点需配置 Hadoop 客户端 (`core-site.xml` + `yarn-site.xml`)，且 `spark-jars.zip` 已上传到 HDFS。

```bash
# 提交标签提取作业
/opt/spark/bin/spark-submit \
  --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.yarn.archive=hdfs://10.100.1.114:9000/user/spark/spark-jars.zip \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=2 \
  --conf spark.executor.memory=4g \
  --conf spark.driver.memory=2g \
  --conf spark.hadoop.fs.defaultFS=hdfs://10.100.1.114:9000 \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore-svc:9083 \
  --conf spark.sql.warehouse.dir=hdfs://10.100.1.114:9000/user/hive/warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --class com.db.course.spark.TagExtractionJob \
  hdfs://10.100.1.114:9000/tmp/db-course-spark.jar \
  --dt 20260605 --hive-db dws

# 提交人群计算作业
/opt/spark/bin/spark-submit \
  --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.yarn.archive=hdfs://10.100.1.114:9000/user/spark/spark-jars.zip \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=2 \
  --conf spark.executor.memory=6g \
  --conf spark.driver.memory=4g \
  --conf spark.hadoop.fs.defaultFS=hdfs://10.100.1.114:9000 \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore-svc:9083 \
  --conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc:2181 \
  --conf spark.hadoop.zookeeper.znode.parent=/hbase \
  --conf spark.sql.warehouse.dir=hdfs://10.100.1.114:9000/user/hive/warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --class com.db.course.spark.CrowdComputeJob \
  hdfs://10.100.1.114:9000/tmp/db-course-spark.jar \
  --dt 20260605 \
  --hbase-namespace default --hbase-table crowd_packet \
  --hbase-zookeeper-quorum zookeeper-svc:2181 --zookeeper-znode-parent /hbase \
  --mysql-url "jdbc:mysql://mysql-svc:3306/db_course?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root \
  --hive-db dws --ads-db ads

# 提交 ALS 推荐作业 [NEW]
/opt/spark/bin/spark-submit \
  --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.yarn.archive=hdfs://10.100.1.114:9000/user/spark/spark-jars.zip \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=2 \
  --conf spark.executor.memory=8g \
  --conf spark.driver.memory=4g \
  --conf spark.hadoop.fs.defaultFS=hdfs://10.100.1.114:9000 \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore-svc:9083 \
  --conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc:2181 \
  --conf spark.sql.crossJoin.enabled=true \
  --conf spark.sql.adaptive.enabled=true \
  --class com.db.course.spark.ALSRecJob \
  hdfs://10.100.1.114:9000/tmp/db-course-spark.jar \
  --dt 20260605 --rec-window 30 --als-rank 10 --als-iter 10 --top-n 50 \
  --hbase-zookeeper-quorum zookeeper-svc:2181
```

### 4.2 方式二: 通过 DolphinScheduler

项目提供了 `scripts/dolphinscheduler-orchestrate.py` 一键创建全部 10 个 Workflow：

```bash
# 一键部署 (清理旧 workflow + 创建新 workflow + 上线调度)
python3 scripts/dolphinscheduler-orchestrate.py --clean

# 仅创建 workflow，不设置调度
python3 scripts/dolphinscheduler-orchestrate.py --skip-schedule

# 仅创建 workflow，不发布上线
python3 scripts/dolphinscheduler-orchestrate.py --skip-release
```

**10 个独立 Workflow:**

| Workflow | 调度 | 任务数 | 执行方式 |
|----------|------|--------|---------|
| `init-hive-tables` | 手动 | 1 (SHELL) | spark-sql local Hive DDL |
| `kafka-to-ods` | 02:00 | 1 (SHELL) | KafkaToOdsJob on YARN |
| `tag-extraction` | 02:30 | 1 (SHELL) | TagExtractionJob on YARN |
| `crowd-compute` | 03:00 | 1 (SHELL) | CrowdComputeJob on YARN |
| `neo4j-graph-build` | 03:00 | 1 (SHELL) | GraphBuildJob java -jar |
| `als-rec` | 04:00 | 1 (SHELL) | ALSRecJob on YARN [NEW] |
| `crowd-expand` | 04:00 | 1 (SHELL) | CrowdExpandProcedure java -jar |
| `redis-cache-warm` | 04:30 | 1 (SHELL) | Crowd API cache warmup [NEW] |
| `flink-streaming-etl` | 手动 | 2 (SHELL) | Flink job deploy + verify |
| `data-generator` | 手动 | 2 (SHELL) | Node.js data generator |

每个 Workflow **独立可触发**，方便单独重跑某个环节（如仅重跑 `crowd-compute` 而不影响其他任务）。

DolphinScheduler 的优势:
- 可视化 DAG 依赖 (每个 Workflow 内部)
- 定时触发 (cron 表达式)
- 失败自动重试
- 独立重跑任一环节
- 补数回溯（可选历史日期重跑）

---

## 5. 查询 HBase 结果

### 5.1 HBase Shell

```bash
# 进入 HBase Shell
docker exec -it db-course-hbase-master hbase shell

# 查看表
hbase> list
# 预期: crowd:crowd_packet

# 扫描某个人群包 (RowKey 前缀扫描)
hbase> scan 'crowd:crowd_packet',
  { STARTROW => '\x01dnuorc_20260605_a3f2',
    LIMIT => 10 }

# 获取行数
hbase> count 'crowd:crowd_packet'
```

### 5.2 通过 API 查询

```bash
# 查询人群包 (HBase 后端)
curl "http://localhost:8081/api/crowd/crowd_dinner_spicy_20260605_a3f2?page=1&size=100"

# 响应:
{
  "code": 0,
  "data": {
    "crowd_id": "crowd_dinner_spicy_20260605_a3f2",
    "user_count": 3800000,
    "users": [
      {"user_id": "u_B4E3A1D02C05", "device_id": "d_A3F2B9C01D04",
       "tags": ["dinner", "spicy", "hotpot"], "add_time": "2026-06-05T02:00:00Z"}
    ]
  },
  "backend": "hbase"
}
```

### 5.3 人群包导出

```bash
# 导出人群包为 CSV
curl -X POST "http://localhost:8081/api/crowd/export" \
  -H "Content-Type: application/json" \
  -d '{
    "crowd_id": "crowd_dinner_spicy_20260605_a3f2",
    "format": "csv"
  }'

# 响应:
{
  "download_url": "/api/crowd/download/e_<export_id>.csv",
  "user_count": 3800000,
  "file_size_bytes": 286000000,
  "backend": "hbase+cache"
}
```

---

## 6. ALSRecJob — ALS 隐式反馈推荐 (NEW)

### 6.1 什么是 ALS 推荐

ALS (Alternating Least Squares) 是一种矩阵分解算法，将用户-物品交互矩阵分解为用户特征矩阵和物品特征矩阵的乘积，用于预测用户对未交互物品的偏好评分。

本项目的 ALSRecJob 基于**隐式反馈**（用户行为而非显式评分）训练模型：

- **正反馈**: 下单 (order) → 伪评分 1.0
- **隐式反馈**: 浏览 (view)、搜索 (search) → 伪评分 0.3~0.5
- **人群增强**: 从 HBase 读取用户所属的人群包 → 交叉连接餐厅特征 → 生成额外伪评分

### 6.2 算法流程

```
用户行为日志 (Hive ODS)
    │
    ├──→ 提取正反馈 (订单) → user_id, restaurant_id, rating=1.0
    ├──→ 提取隐式反馈 (浏览/搜索) → user_id, restaurant_id, rating=0.3~0.5
    │
    └──→ HBase 读取人群包成员
         ↓
    用户-人群 交叉连接 餐厅-人群类别 → 人群增强伪评分 (max 200 per user)
         ↓
    ALS.trainImplicit() → 用户因子矩阵 + 餐厅因子矩阵
         ↓
    为每个用户推荐 Top-N 餐厅 → Hive ADS (ads.ads_als_rec) + HBase (crowd:als_rec)
```

### 6.3 命令行参数

| 参数 | 默认值 | 说明 |
|------|-------|------|
| `--dt` | (必填) | 业务日期 yyyyMMdd |
| `--rec-window` | 30 | 行为历史窗口 (天) |
| `--als-rank` | 10 | ALS 隐因子维度 |
| `--als-iter` | 10 | ALS 最大迭代次数 |
| `--top-n` | 50 | 每用户推荐数 |
| `--max-pseudo-per-user` | 200 | 每用户最大人群伪评分数 |
| `--hbase-zookeeper-quorum` | zookeeper-svc:2181 | HBase ZK 地址 |

### 6.4 验证输出

```bash
# 检查 Hive ADS 中的推荐结果
hive -e "SELECT user_id, restaurant_id, predicted_score, rank
         FROM ads.ads_als_rec WHERE dt='20260605'
         ORDER BY user_id, rank LIMIT 20;"

# 检查 HBase 中的推荐
hbase> scan 'crowd:als_rec', { LIMIT => 10 }

# 通过 API 查询某用户的推荐
curl "http://localhost:8081/api/crowd/als-rec?user_id=u_B4E3A1D02C05&top_n=10"
```

---

## 7. 性能调优技巧

| 参数 | 建议值 | 说明 |
|------|-------|------|
| `spark.sql.shuffle.partitions` | 200-400 | Shuffle 分区数, 不宜过大 |
| `spark.executor.memory` | 8g | 每个 Executor 内存 |
| `spark.executor.cores` | 4 | 每个 Executor CPU 核数 |
| `spark.executor.instances` | 20-30 | Executor 数量 |
| `spark.shuffle.compress` | true | Shuffle 阶段启用压缩 |
| `spark.serializer` | Kryo | 比 Java 序列化快 10x |
| `spark.hbase.bulkload.enabled` | true | 开启 HBase BulkLoad |

### 常见调优场景

```
场景1: Shuffle 数据量大 (标签聚合)
  方案: 增加 shuffle.partitions + 开启压缩

场景2: HBase 写入慢
  方案: 开启 BulkLoad, 不要用逐条 Put

场景3: OOM (内存溢出)
  方案: 增大 executor.memory, 减少 executor.cores

场景4: 数据倾斜 (某个 key 数据量特别大)
  方案: 加盐 (salt) → 先打散再聚合
```

---

## 8. 验证作业输出

```bash
# 1. 检查 Spark 日志
yarn logs -applicationId application_20260605_xxxxx

# 2. 检查 HBase 人群包行数
echo "count 'crowd:crowd_packet'" | hbase shell

# 3. 对比 Hive ADS 层
hive -e "SELECT crowd_id, COUNT(*) FROM ads_crowd_packet WHERE dt='20260605' GROUP BY crowd_id;"

# 4. 通过 API 验证
curl "http://localhost:8081/api/benchmark/crowd-query?crowd_id=crowd_dinner_spicy_20260605_a3f2"
```

---

## 9. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| Spark 任务 OOM | 数据倾斜或分区数不足 | 增加 `spark.sql.shuffle.partitions` |
| HBase 查询慢 | RowKey 设计不合理 | 确认 crowd_id 前缀在 RowKey 头部 |
| BulkLoad 失败 | HFile 与 HBase 版本不兼容 | 检查 HBase 和 Spark 版本 |
| DWS 表为空 | ODS 分区未修复 | 先执行 `MSCK REPAIR TABLE` |
| 人群包用户数异常 | 标签条件写错 | 检查 UDF 中的过滤逻辑 |

---

## 下一步

人群计算完成后，进入 [教程 10: Neo4j 图扩展](10-neo4j-graph.md) 学习图关系人群扩展。
