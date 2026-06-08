# 教程 5: Spark 人群计算 — 标签提取与人群包生成

> 目标: 理解 Spark 从 Hive 读取数据、提取用户标签、计算人群包、并通过 BulkLoad 写入 HBase 的完整流程。

---

## 1. 批处理流水线

```
DolphinScheduler (每日凌晨02:00触发)
    │
    ├── 1. check_ods_partition ── 检查ODS数据就绪
    │
    ├── 2. spark_tag_extraction ── 从 Hive ODS 提取用户标签 → DWS
    │
    ├── 3. neo4j_graph_build ──── 构建用户-餐厅图关系
    │
    ├── 4. spark_crowd_compute ── 用户标签交并差 → HBase BulkLoad
    │
    └── 5. redis_cache_warm ──── 热门人群包预热到Redis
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

### 4.1 方式一: spark-submit

```bash
# 提交标签提取作业
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --class com.db.course.spark.TagExtractionJob \
  --driver-memory 4g \
  --executor-memory 8g \
  --executor-cores 4 \
  --num-executors 20 \
  --conf spark.sql.shuffle.partitions=200 \
  db-course-spark/target/db-course-spark-1.0.jar \
  --dt=20260605

# 提交人群计算作业
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --class com.db.course.spark.CrowdComputeJob \
  --driver-memory 4g \
  --executor-memory 8g \
  --executor-cores 4 \
  --num-executors 30 \
  --conf spark.hbase.bulkload.enabled=true \
  db-course-spark/target/db-course-spark-1.0.jar \
  --dt=20260605 \
  --hbase-table=crowd:crowd_packet
```

### 4.2 方式二: 通过 DolphinScheduler

在 DolphinScheduler Web UI 中创建 Spark 任务节点:

```
项目:   db-course-crowd
DAG名:  crowd-daily-batch
调度:   0 2 * * * (每天凌晨2点)

任务节点:
  1. check_ods_partition (SQL)
  2. spark_tag_extraction (SPARK 类型)
  3. neo4j_graph_build (SHELL 类型)
  4. spark_crowd_compute (SPARK 类型)
  5. redis_cache_warm (SHELL 类型)
```

DolphinScheduler 的优势:
- 可视化 DAG 依赖
- 定时触发
- 失败自动重试 (3 次)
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

## 6. 性能调优技巧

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

## 7. 验证作业输出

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

## 8. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| Spark 任务 OOM | 数据倾斜或分区数不足 | 增加 `spark.sql.shuffle.partitions` |
| HBase 查询慢 | RowKey 设计不合理 | 确认 crowd_id 前缀在 RowKey 头部 |
| BulkLoad 失败 | HFile 与 HBase 版本不兼容 | 检查 HBase 和 Spark 版本 |
| DWS 表为空 | ODS 分区未修复 | 先执行 `MSCK REPAIR TABLE` |
| 人群包用户数异常 | 标签条件写错 | 检查 UDF 中的过滤逻辑 |

---

## 下一步

人群计算完成后，进入 [教程 6: Neo4j 图扩展](06-neo4j-graph.md) 学习图关系人群扩展。
