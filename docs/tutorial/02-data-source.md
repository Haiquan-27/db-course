# 实验 2 · 数据生成与埋点

> 这是整条管道的**数据源头**。本实验偏**理解**而非构建：搞清楚那批"看似真实"的餐厅/菜品/用户/行为数据是怎么来的，一次用户点击是怎么从浏览器走到 Kafka 的。代码任务很轻——读懂一条埋点事件结构 + 调 profile 参数看数据量。

---

## 1. 实验目标与观察点

**目标**

- 理解数据来源：种子文件 + 行为 profile + 数据生成器（Node.js），如何变成 MySQL 业务表和 Kafka 上的埋点流。
- 读懂一条埋点事件（TrackEvent）的 21 字段结构——它是后续整条管道的"最小数据单元"。
- 在 DolphinScheduler 里运行 `data-generator` workflow，验证数据落库 / 进 Kafka。

**观察点**

- **数据形态**：餐厅名/菜品名/用户活跃度是否符合真实分布（一线人口多、火锅均价高于快餐、头部用户贡献多数行为）。
- **数据规模随 profile 变化**：从 `demo`（千级）到 `lab`（百万级）再到 `full_day`（亿级），跨 5 个数量级。
- **埋点 → Kafka 链路**：浏览器 POST → dining-api 写 `events.log` → Flume sidecar → Kafka `track-raw-<id>`，是否端到端打通。
- **为什么是这条链路**：dining-api 与 crowd-api 之间**唯一耦合就是 `events.log`**——A 写文件、Flume 采集、Kafka 解耦，下游（实验 3 的 Flink）只消费 Kafka。这是工业界典型的"日志解耦"模式。

---

## 2. 背景与 I/O

> 整体架构见 [数据流转图](../architecture/data-flow.md)。一句话：用户在点餐平台（系统 A）的每次操作都变成一条 TrackEvent，经埋点 SDK → dining-api → Logback 日志 → Flume sidecar → Kafka `track-raw-<id>`，最终被实验 3 的 Flink 作业消费。dining-api 自己的业务数据（餐厅/菜品/订单）则直接落 MySQL。

**本实验 I/O**

```
输入
  ├── scripts/data-generator/profiles.yml      行为参数（用户数 / 天数 / 并发 / QPS）
  └── scripts/data-generator/seed/             种子（餐厅/菜品/地理/姓氏/行为模板）
        ├── restaurants/    连锁 + 独立餐厅
        ├── dishes/         13 种菜系菜品
        ├── geo/            城市/区县/菜系亲和度
        ├── users/          百家姓/常用名/号段
        └── behavior/       用餐时段权重 + 马尔可夫旅程模板

输出
  ├── MySQL  db_course_dining_<id>             业务表
  │            t_user / t_restaurant / t_menu_item /
  │            t_menu_category / t_menu_sku / t_order / t_order_item /
  │            t_id_mapping / t_track_event
  ├── MySQL  db_course_crowd_<id>              广告侧表
  │            t_advertiser / t_ad_campaign
  └── Kafka  track-raw-<id>   (16 分区)        埋点事件流
```

**关键事实**（核对源码得出）：

- 数据生成器入口是 `scripts/data-generator/master-coordinator.js`，由 `--profile / --mode / --api-base` 控制。`workers / max_qps / batch_size / days` 等**不是 CLI flag，而是写在 `profiles.yml` 里**——要调并发请改 profile。
- 装载器是 `inject-data.js`（不是 Python），它直接用 `mysql2` 批量 INSERT，不走中间 SQL 文件；`generate-seed-sql.js` 是另一条路径，把种子文件转成 `seed_sql/*.sql` 备用（产出 `t_restaurant / t_menu_item / t_menu_category / t_menu_sku / t_advertiser / t_ad_campaign` 六张表的 INSERT）。学生只跑 workflow，不碰这两个脚本。
- Worker 类就叫 `Worker`（`worker.js` 里 `export class Worker`），默认 `mode='http'`（axios 批量 POST 到 `/api/v1/track/batch`）；`playwright` 模式才启动无头浏览器回放。
- 埋点落盘：dining-api 通过 `@TrackEventLog` AOP 切面（`TrackEventLogAspect`）+ Logback 写 `/var/log/db-course/track/events.log`，**FixedWindowRollingPolicy + SizeBasedTriggeringPolicy 64MB** 才滚动（避免 inode 频繁变化影响 Flume 采集）。
- Flume sidecar 配置文件 `config/flume-track.conf`：**Spooldir Source**（监控 `track/` 目录）→ **File Channel**（崩溃不丢）→ **Kafka Sink**（topic `track-raw`）。注意是 spooldir，不是 TAILDIR。
- Kafka topic `track-raw`（`config/kafka-setup.sh`）：**16 分区，RF=1**，保留 7 天，对应 Flink 并行度 16。

---

## 3. 数据链路（理解为主）

```mermaid
flowchart LR
    P["profiles.yml<br/>+ seed/"] --> G["data-generator<br/>master-coordinator.js"]
    G -->|"HTTP POST<br/>/api/v1/track/batch"| D["dining-api"]
    D -->|"mysql2 / JPA"| M["MySQL<br/>db_course_dining_&#60;id&#62;"]
    D -->|"@TrackEventLog AOP<br/>+ Logback"| L["events.log<br/>/var/log/db-course/track/"]
    L -->|"Spooldir Source<br/>64MB 滚动"| F["Flume sidecar"]
    F -->|"File Channel<br/>→ Kafka Sink"| K["Kafka<br/>track-raw-&#60;id&#62; 16 分区"]
```

各环节职责：

| 环节 | 角色 | 关键参数 |
|------|------|---------|
| data-generator | 生成用户旅程、按 QPS 限速回放 | `--profile`（用户数/天数/QPS 在 yml 里） |
| dining-api | 接收埋点 → 落 MySQL + 写 events.log | `@TrackEventLog` 切面、`TRACK_LOGGER` |
| events.log | A/B 系统唯一耦合点 | FixedWindow + 64MB 滚动 |
| Flume sidecar | 采集日志 → Kafka | spooldir + File Channel + Kafka Sink |
| Kafka `track-raw-<id>` | 解耦缓冲，下游 Flink 消费 | 16 分区，保留 7 天 |

---

## 4. 你的代码任务（轻）

学生**不部署、不打包**。本实验目的是让你在跑实验 3 之前先看清一条埋点事件长什么样。

### 任务 4.1：读懂一条 TrackEvent

下面是 TrackEvent 在 Kafka 上的真实 JSON 形态（**21 字段**，与 `db-course-common` 的 `TrackEvent.java` 一一对应，`@JsonNaming(SnakeCaseStrategy)` 把驼峰自动转下划线）：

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

字段分类（21 个）：

| 类别 | 字段 |
|------|------|
| 标识（4） | `event_id` / `device_id` / `user_id` / `session_id` |
| 行为（4） | `event_type` / `page_url` / `element_id` / `restaurant_id` |
| 测量（2） | `duration_ms` / `event_time` |
| 上下文（4） | `city` / `district` / `device_type` / `os_type` |
| 归因（3） | `referrer` / `utm_source` / `utm_medium` / `utm_campaign`（4，归因组） |
| 网络（2） | `ip` / `user_agent` |
| 扩展（1） | `extra_data`（JSON 字符串，放任意附加字段） |
| 营销（1） | `utm_campaign`（与归因合并计数，见上） |

> 严格 21 字段清单见 `db-course-common/.../TrackEvent.java`——实验 3 的 Flink 作业会用 `TrackEventDeserializationSchema` 把上面这行 JSON 反序列化成 `TrackEvent` 对象。

**思考（不必提交）**：脏数据为什么是"跳过"而不是"抛异常"？如果改成抛异常，Flink 作业会发生什么？这和"exactly-once / at-least-once"语义有什么关系？答案在实验 3 揭晓。

### 任务 4.2：感受 profile 对数据规模的影响

打开 `scripts/data-generator/profiles.yml`，对照下表填空（不要改文件，只在笔记里答）：

| profile | total_users | days | workers | max_qps | 粗估单次运行事件量级 |
|---------|-------------|------|---------|---------|---------------------|
| demo | 1,000 | 3 | 1 | 5 | 千 ~ 万 |
| lab | 500,000 | 7 | 4 | 500 | ____________ |
| inject | 1,000,000 | 30 | 8 | 5,000 | ____________ |
| production | 10,000,000 | 30 | 16 | 10,000 | ____________ |
| full_day | 50,000,000 | 1 | 16 | 10,000 | ____________ |

> 提示：单用户日均事件数服从幂律（头部 1% 用户 85 次/天，尾部 80% 用户仅 1.4 次/天），所以"事件量 ≈ 用户数 × 天数 × 加权日均事件数"。量级估算即可。

**量级参考（自检表）**——填空写完后对一下（数量级对得上即可）：

| profile | 用户数 × 天数 | 大致事件量级 | 说明 |
|---------|--------------|-------------|------|
| `demo` | 1k × 3 | **千级**（~10³） | 演示/调试，单机几秒跑完，主要看链路通不通 |
| `lab` | 50 万 × 7 | **百万级**（~10⁶） | 课堂默认 profile，能撑起 HBase/MySQL 延迟差异 |
| `inject` | 100 万 × 30 | **亿级**（~10⁸，Kafka 侧） | 压测 Kafka 吞吐 + Flume 采集，QPS=5000 会触发背压 |
| `production` | 1000 万 × 30 | **十亿级**（~10⁹） | 模拟生产规模，单机跑不完，仅供观察 DS 任务分布 |
| `full_day` | 5000 万 × 1 | **单日千万级**（~10⁷） | 短时间高并发灌入单日数据，验证 Flink 实时落盘 |

> 关注**两个跨数量级跃迁**：① `demo → lab`（千→百万，HBase/MySQL 延迟差开始显现）；② `lab → inject`（百万→亿，Kafka 分区与 Flink 并行度开始成为瓶颈）。这两个拐点正是后续实验要量化对比的地方。

---

## 5. 参考实现

本实验你不需要写管道 job（数据生成器是 Node.js 脚本，不是大数据 job）。如果好奇它内部怎么工作，对照下面几个文件读：

| 文件 | 作用 |
|------|------|
| `scripts/data-generator/master-coordinator.js` | 入口协调器：加载 profile/seed → 按天生成事件 → TokenBucket 限速 → 分发到 worker |
| `scripts/data-generator/worker.js` | `class Worker`：默认 http 模式批量 POST `/api/v1/track/batch`，playwright 模式启动无头浏览器 |
| `scripts/data-generator/generate-seed-sql.js` | 把 seed YAML/CSV 转成 `seed_sql/*.sql`（6 张维表 INSERT） |
| `scripts/data-generator/inject-data.js` | 用 `mysql2` 直接批量 INSERT 业务表，不走中间 SQL 文件 |
| `db-course-dining/.../TrackEventLogAspect.java` | `@TrackEventLog` AOP 切面：方法返回后构造 TrackEvent 调 `trackService.receiveEvent` |
| `db-course-dining/.../logback-spring.xml` | `TRACK_FILE` appender：FixedWindow + 64MB → `events.log` / `events.%i.log` |
| `config/flume-track.conf` | Flume agent a1：spooldir → file channel → kafka sink |
| `config/kafka-setup.sh` | 建 topic `track-raw`（16 分区 RF=1）/ `track-clean`（8 分区） |

---

## 6. 运行与验证

学生环境已预部署：dining-api / Flume sidecar / Kafka / MySQL 都在跑，data-generator 的脚本由 CI 打包并注册到 DolphinScheduler。**学生只需在 DolphinScheduler 里运行 workflow**。

### 6.1 在 DolphinScheduler 运行 workflow

1. 打开 DolphinScheduler：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，登录学生账号，进入项目 `db-course-<你的学号>`。
2. 找到 `data-generator` workflow（CI 已注册）。它通常包含两类任务节点：
   - `seed-inject`：调用 `inject-data.js`，把种子数据 + 批量用户/订单灌进 MySQL。
   - `generate-events`：调用 `master-coordinator.js --profile <选定 profile>`，向 dining-api 回放行为事件。
3. 选参数（典型：先 `profile=demo` 跑通，再切 `lab`），点 **运行**，在 DAG 视图里观察任务状态和日志。

> 不要在本机 `node master-coordinator.js`——数据生成器跑在 DS worker 上，直接连公用基础设施。

### 6.2 验证 MySQL 业务表

```bash
# 进入你的 dining 库（库名带学号后缀）
mysql -h mysql-svc.db-course-<id>.svc.sspu.local -uroot -p<pwd> db_course_dining_<id>

# 餐厅 / 菜品 / 订单
SELECT COUNT(*) FROM t_restaurant;
SELECT COUNT(*) FROM t_menu_item;
SELECT COUNT(*) FROM t_order;

# 看一条真实订单（验证"真实感"——餐厅名、菜品名应是中文）
SELECT o.order_id, o.actual_amount, o.status, r.name AS restaurant, o.create_time
FROM t_order o JOIN t_restaurant r USING(restaurant_id)
ORDER BY o.create_time DESC LIMIT 3;
```

### 6.3 验证埋点 → Kafka 链路

```bash
# ① 看埋点日志文件（一行一条 JSON，dining-api 写出来的）
tail -n 2 /var/log/db-course/track/events.log

# ② 直接消费 Kafka，确认 Flume 把日志推了过来
kafka-console-consumer.sh \
  --bootstrap-server kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<id> \
  --max-messages 3 --timeout-ms 10000
```

两条命令看到的 JSON 内容应一致（差几个 event_id 正常，消费和落盘有微秒级时间差）。这就完成了从浏览器到 Kafka 的端到端验证。

> 如果 ② 消费不到：先确认 ① 有新行写入；再确认 Flume sidecar 容器在跑（日志在 `/var/log/flume/`）；最后确认 topic 名带对了学号后缀 `track-raw-<id>`。

---

## 7. 观察与思考

### 7.1 不同存储后端的"数据形态"对比

本实验主要产生两类数据：**结构化业务数据**（落 MySQL）和**半结构化埋点流**（进 Kafka）。后续实验会让这两类数据流向 HBase / Neo4j / MongoDB / Hive 等不同后端，体会"同一份数据、不同存储"的差异。提前感受：

| 数据类型 | 这里产生的位置 | 后续最适合的存储 | 为什么 |
|---------|--------------|----------------|--------|
| 业务维表（餐厅/菜品） | MySQL `t_restaurant` 等 | MySQL / Hive ORC | 强结构、低频写、需要事务和 JOIN |
| 用户行为流（TrackEvent） | Kafka `track-raw` | HBase / Hive 分区表 | 海量、追加写、按 rowkey/分区扫描 |
| 设备↔用户 ID 映射 | MySQL `t_id_mapping` | HBase / Redis | 高频点查，需 O(1) 查询 |
| 广告创意（嵌套 JSON） | MySQL `t_ad_campaign` | MongoDB / MySQL JSON 列 | 半结构化、字段会变 |

### 7.2 思考题

1. **幂律的代价**：`profiles.yml` 里 `lab` profile 的 `max_qps=500`，但头部 1% 用户一天能产生 85 个事件。如果 50 万用户同时活跃，QPS 上限会成为瓶颈吗？瓶颈会表现在哪里（dining-api / Flume / Kafka）？
2. **解耦的代价**：dining-api 把埋点写文件再交给 Flume，而不是直接 `producer.send()` 到 Kafka。这种"日志解耦"换来了什么、付出了什么？（提示：考虑 dining-api 重启、Kafka 抖动、可观测性。）
3. **滚动策略的选择**：Logback 用 `FixedWindowRollingPolicy + SizeBasedTriggeringPolicy 64MB`，而不是按时间每分钟滚动。为什么？（提示：Flume spooldir 是按"文件"采集的，文件数太多会怎样？）
4. **profile 切换**：从 `demo` 切到 `lab`，数据量跨 3 个数量级。后续实验里，哪些后端（HBase / MySQL / Neo4j）会最先感受到压力？

---

## 下一步

数据已经躺在 MySQL 和 Kafka 里了。下一个实验 [实验 3 · 实时管道（Flink ETL）](03-flink-consumer.md) 会消费 `track-raw-<id>` 这条 Kafka 流，做清洗、富化、落 HDFS / Redis / MySQL，把"原始事件"变成"可查询的实时指标"。
