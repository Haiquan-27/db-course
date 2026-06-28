# 实验 2 · 数据生成与埋点采集

> 本实验讲清楚两件事：① 学生环境里那批"看似真实"的餐厅 / 菜品 / 用户 / 行为数据是怎么来的；② 一次用户点击是怎么从浏览器走到 Kafka 的。学生不需要自己部署数据生成器，只需理解数据形态、读懂一条埋点事件、并能在 DolphinScheduler 里跑通"种子装载 / 数据生成"workflow，观察不同 profile 下数据规模的变化。

---

## 1. 实验目标与观察点

**目标**

- 理解本系统的数据来源：种子文件 + 行为 profile + 数据生成器（Node.js），它们如何变成 MySQL 业务表和 Kafka 上的埋点流。
- 读懂一条埋点事件（TrackEvent）的字段结构，理解它为什么是后续整条大数据管道的"最小数据单元"。
- 在 DolphinScheduler 里运行 `data-generator` workflow，并验证数据落库 / 进 Kafka。

**观察点**

- **数据形态**：餐厅名、菜品名、用户活跃度是否符合真实分布（一线人口多、火锅均价高于快餐、5% 头部用户贡献 30%+ 行为）。
- **数据规模随 profile 变化**：从 `demo`（千级）到 `lab`（百万级）再到 `full_day`（亿级），数据量跨 5 个数量级。
- **埋点 → Kafka 链路**：浏览器 POST → dining-api 写 `events.log` → Flume sidecar → Kafka `track-raw`，这条链路是否端到端打通。
- **为什么是这条链路**：dining-api 与 crowd-api 之间**唯一的耦合就是 `events.log`**——A 写文件、Flume 采集、Kafka 解耦，下游（实验 3 的 Flink）只消费 Kafka。这是工业界典型的"日志解耦"模式。

---

## 2. 背景与 I/O

> 整体架构见 [数据流转图](../architecture/data-flow.md)。一句话：用户在点餐平台（系统 A）的每一次操作，都会变成一条 TrackEvent，经埋点 SDK → dining-api → Logback 日志 → Flume sidecar → Kafka `track-raw`，最终被实验 3 的 Flink 作业消费。dining-api 自己的业务数据（餐厅 / 菜品 / 订单）则直接落 MySQL。

**本实验 I/O**

```
输入
  ├── scripts/data-generator/profiles.yml        行为参数（用户数 / 天数 / 并发 / QPS）
  └── scripts/data-generator/seed/                种子（餐厅/菜品/地理/姓氏/行为模板）
        ├── restaurants/  连锁 + 独立餐厅
        ├── dishes/       13 种菜系菜品
        ├── geo/          城市/区县/菜系亲和度
        ├── users/        百家姓/常用名/号段
        └── behavior/     用餐时段权重 + 马尔可夫旅程模板

输出
  ├── MySQL  db_course_dining_<id>                业务表
  │            t_user / t_restaurant / t_menu_item /
  │            t_menu_category / t_menu_sku / t_order / t_order_item /
  │            t_id_mapping / t_track_event
  ├── MySQL  db_course_crowd_<id>                 广告侧表
  │            t_advertiser / t_ad_campaign
  └── Kafka  track-raw-<id>   (16 分区)           埋点事件流
```

**关键事实**（核对源码得出，与某些旧文档表述不一致时以这里为准）：

- 数据生成器入口是 `scripts/data-generator/master-coordinator.js`，由 `--profile / --mode / --api-base` 控制。`workers / max_qps / batch_size / days` 等**不是 CLI flag，而是写在 `profiles.yml` 里**——要调并发请改 profile。
- 装载器是 `inject-data.js`（不是 Python），它直接用 `mysql2` 批量 INSERT，不走中间 SQL 文件；`generate-seed-sql.js` 是另一条路径，把种子文件转成 `seed_sql/*.sql` 备用。学生只跑 workflow，不碰这两个脚本。
- Worker 类就叫 `Worker`（`worker.js` 里 `export class Worker`），默认 `mode='http'`（axios 批量 POST 到 `/api/v1/track/batch`）；`playwright` 模式才启动无头浏览器回放。
- 埋点落盘：dining-api 通过 `@TrackEventLog` AOP 切面 + Logback 写 `/var/log/db-course/track/events.log`，**FixedWindowRollingPolicy + SizeBasedTriggeringPolicy 64MB** 才滚动（避免 inode 频繁变化影响 Flume 采集）。
- Flume sidecar 配置文件 `config/flume-track.conf`：**Spooldir Source**（监控 `track/` 目录）→ **File Channel**（崩溃不丢）→ **Kafka Sink**（topic `track-raw`）。注意是 spooldir，不是 TAILDIR。
- Kafka topic `track-raw`（`config/kafka-setup.sh`）：**16 分区，RF=1**，保留 7 天，对应 Flink 并行度 16。

---

## 3. 你的代码任务

学生**不部署、不打包**。本实验的代码任务是"读懂 + 小改"，目的是让你在跑实验 3 之前，先看清楚一条埋点事件到底长什么样。

### 任务 3.1：读懂一条 TrackEvent

下面是 TrackEvent 在 Kafka 上的真实 JSON 形态（21 字段，与 `db-course-common` 的 `TrackEvent.java` 一一对应）：

```json
{
  "event_id": "e_20260605A3F2B9C",
  "device_id": "d_A3F2B9C01D04",
  "user_id": "u_B4E3A1D02C05",
  "event_type": "page_view",
  "page_url": "/restaurant/r_001",
  "element_id": null,
  "restaurant_id": "r_001",
  "duration_ms": 45000,
  "city": "上海",
  "district": "浦东新区",
  "device_type": "mobile",
  "os_type": "ios",
  "extra_data": "{\"source\":\"ad_banner\"}",
  "event_time": "2026-06-05T18:30:00.000",
  "ip": null,
  "user_agent": null,
  "session_id": null,
  "referrer": null,
  "utm_source": null,
  "utm_medium": null,
  "utm_campaign": null
}
```

实验 3 的 Flink 作业会用 `TrackEventDeserializationSchema` 把上面这行 JSON 反序列化成对象。下面是它的骨架（来自 `db-course-flink`），**关键的字段解析被抽掉了，请你补全**：

```java
// db-course-flink/.../TrackEventDeserializationSchema.java （骨架，已简化）
public class TrackEventDeserializationSchema implements KafkaDeserializationSchema<TrackEvent> {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public TrackEvent deserialize(ConsumerRecord<byte[], byte[]> record) throws IOException {
        if (record.value() == null || record.value().length == 0) return null;
        try {
            // TODO: 你来填 —— 把 record.value() 这段 JSON 字节
            //       反序列化成一个 TrackEvent 对象并返回。
            //       提示: ObjectMapper.readValue(byte[], Class)
            //             失败时（脏数据）按现有约定返回 null，让 Flink 跳过。
            return ____________________________;
        } catch (Exception e) {
            return null;   // 脏数据直接丢弃，不阻塞管道
        }
    }

    @Override public boolean isEndOfStream(TrackEvent n) { return false; }
    @Override public TypeInformation<TrackEvent> getProducedType() {
        return TypeInformation.of(TrackEvent.class);
    }
}
```

> 思考（不必提交）：脏数据为什么是"跳过"而不是"抛异常"？如果改成抛异常，Flink 作业会发生什么？这和"exactly-once / at-least-once"语义有什么关系？答案在实验 3 揭晓。

### 任务 3.2：感受 profile 对数据规模的影响

打开 `scripts/data-generator/profiles.yml`，对照下表填空（不要改文件，只在笔记里答）：

| profile | total_users | days | workers | max_qps | 粗估单次运行产生的事件量级 |
|---------|-------------|------|---------|---------|--------------------------|
| demo | 1,000 | 3 | 1 | 5 | 千 ~ 万 |
| lab | 500,000 | 7 | 4 | 500 | ____________ |
| inject | 1,000,000 | 30 | 8 | 5,000 | ____________ |
| production | 10,000,000 | 30 | 16 | 10,000 | ____________ |
| full_day | 50,000,000 | 1 | 16 | 10,000 | ____________ |

> 提示：单用户日均事件数服从幂律（头部 1% 用户 85 次/天，尾部 80% 用户仅 1.4 次/天），所以"事件量 ≈ 用户数 × 天数 × 加权日均事件数"。量级估算即可，不用精确。

**量级参考（自检表）**——上面填空写完后，对一下这张表（数量级对得上即可，精确值取决于幂律采样的随机性）：

| profile | 用户数 × 天数 | 大致事件量级 | 说明 |
|---------|--------------|-------------|------|
| `demo` | 1k × 3 | **千级**（~10³） | 演示/调试用，单机几秒跑完，主要看链路通不通 |
| `lab` | 50 万 × 7 | **百万级**（~10⁶） | 课堂默认 profile，能撑起 HBase/MySQL 的延迟差异 |
| `inject` | 100 万 × 30 | **亿级**（~10⁸，Kafka 侧） | 压测 Kafka 吞吐 + Flume 采集，QPS=5000 会触发背压 |
| `production` | 1000 万 × 30 | **十亿级**（~10⁹） | 模拟生产规模，单机跑不完，仅供观察 DS 任务分布 |
| `full_day` | 5000 万 × 1 | **单日千万级**（~10⁷） | 短时间高并发灌入单日数据，验证 Flink 实时落盘 |

> 对照时关注**两个跨数量级的跃迁**：① `demo → lab`（千→百万，跨 3 个量级，HBase/MySQL 延迟差开始显现）；② `lab → inject`（百万→亿，Kafka 分区与 Flink 并行度开始成为瓶颈）。这两个拐点正是后续实验 3/4/5 要量化对比的地方。

---

## 4. 运行与验证

学生环境已预部署：dining-api / Flume sidecar / Kafka / MySQL 都在跑，data-generator 的 jar 由 CI 自动打包并注册到 DolphinScheduler。**学生只需要在 DolphinScheduler 里运行 workflow**。

### 4.1 在 DolphinScheduler 运行 workflow

1. 打开 DolphinScheduler：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，登录你的学生账号，进入项目 `db-course-<你的学号>`。
2. 找到 `data-generator` workflow（CI 已注册）。它通常包含两类任务节点：
   - `seed-inject`：调用 `inject-data.js`，把种子数据 + 批量用户/订单灌进 MySQL。
   - `generate-events`：调用 `master-coordinator.js --profile <选定 profile>`，向 dining-api 回放行为事件。
3. 选择参数（典型：`profile=demo` 先跑通，再切 `lab`），点 **运行**，在 DAG 视图里观察任务状态和日志。

> 不要在本机 `node master-coordinator.js` —— 数据生成器跑在 DS worker 上，直接连公用基础设施。

### 4.2 验证 MySQL 业务表

```bash
# 进入你的 dining 库（库名带学号后缀）
mysql -h mysql-svc.db-course-<id>.svc.sspu.local -uroot -p<pwd> db_course_dining_<id>

# 餐厅 / 菜品 / 订单
SELECT COUNT(*) FROM t_restaurant;
SELECT COUNT(*) FROM t_menu_item;
SELECT COUNT(*) FROM t_order;

# 看一条真实订单（验证"真实感"——餐厅名、菜品名应该是中文）
SELECT o.order_id, o.actual_amount, o.status, r.name AS restaurant, o.create_time
FROM t_order o JOIN t_restaurant r USING(restaurant_id)
ORDER BY o.create_time DESC LIMIT 3;
```

### 4.3 验证埋点 → Kafka 链路

```bash
# ① 看埋点日志文件（一行一条 JSON，dining-api 写出来的）
tail -n 2 /var/log/db-course/track/events.log

# ② 直接消费 Kafka，确认 Flume 把日志推了过来
kafka-console-consumer.sh \
  --bootstrap-server kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<id> \
  --max-messages 3 --timeout-ms 10000
```

两条命令看到的 JSON 内容应该一致（差几个 event_id 是正常的，因为消费和落盘有微秒级时间差）。这就完成了从浏览器到 Kafka 的端到端验证。

> 如果 ② 消费不到：先确认 ① 有新行写入；再确认 Flume sidecar 容器在跑（日志在 `/var/log/flume/`）；最后确认 topic 名带对了学号后缀 `track-raw-<id>`。

---

## 5. 观察与思考

### 5.1 不同存储后端的"数据形态"对比

本实验主要产生两类数据：**结构化业务数据**（落 MySQL）和**半结构化埋点流**（进 Kafka）。后续实验 3-10 会让这两类数据流向 HBase / Neo4j / MongoDB / Hive 等不同后端，体会"同一份数据、不同存储"的差异。提前感受下：

| 数据类型 | 这里产生的位置 | 后续最适合的存储 | 为什么 |
|---------|--------------|----------------|--------|
| 业务维表（餐厅/菜品） | MySQL `t_restaurant` 等 | MySQL / Hive ORC | 强结构、低频写、需要事务和 JOIN |
| 用户行为流（TrackEvent） | Kafka `track-raw` | HBase / Hive 分区表 | 海量、追加写、按 rowkey/分区扫描 |
| 设备↔用户 ID 映射 | MySQL `t_id_mapping` | HBase / Redis | 高频点查，需 O(1) 查询 |
| 广告创意（嵌套 JSON） | MySQL `t_ad_campaign` | MongoDB / MySQL JSON 列 | 半结构化、字段会变 |

### 5.2 思考题

1. **幂律的代价**：`profiles.yml` 里 `lab` profile 的 `max_qps=500`，但头部 1% 用户一天能产生 85 个事件。如果 50 万用户同时活跃，QPS 上限会成为瓶颈吗？瓶颈会表现在哪里（dining-api / Flume / Kafka）？
2. **解耦的代价**：dining-api 把埋点写文件再交给 Flume，而不是直接 `producer.send()` 到 Kafka。这种"日志解耦"换来了什么、付出了什么？（提示：考虑 dining-api 重启、Kafka 抖动、可观测性。）
3. **滚动策略的选择**：Logback 用 `FixedWindowRollingPolicy + SizeBasedTriggeringPolicy 64MB`，而不是按时间每分钟滚动。为什么？（提示：Flume spooldir 是按"文件"采集的，文件数太多会怎样？）
4. **profile 切换**：从 `demo` 切到 `lab`，数据量跨 3 个数量级。后续实验里，哪些后端（HBase / MySQL / Neo4j）会最先感受到压力？这恰好是实验 4-10 要回答的问题。

---

## 下一步

数据已经躺在 MySQL 和 Kafka 里了。下一个实验 [03 · 实时管道（Flink ETL）](03-flink-pipeline.md) 会消费 `track-raw` 这条 Kafka 流，做清洗、富化、落 HDFS / Redis / MySQL，把"原始事件"变成"可查询的实时指标"。
