# 实验 2 · 数据生成与埋点

整条管道的数据源头在这里。这个实验偏理解：搞清楚那批"看起来挺真实"的餐厅/菜品/用户/行为数据是怎么来的，一次用户点击是怎么从浏览器走到 Kafka 的。代码任务很轻，主要是读懂一条埋点事件结构、调 profile 参数看数据量变化。

---

## 数据从哪来

数据生成器（Node.js）读两份输入：种子文件和行为参数。种子文件里是餐厅、菜品、地理、姓氏、行为模板；参数文件控制用户数、天数、并发、QPS。生成器按这些参数回放用户旅程，把每次操作变成一条 TrackEvent。

业务数据（餐厅、菜品、订单）直接落 MySQL。埋点事件走另一条路：dining-api 收到请求后，通过 Logback 把事件写进 `events.log`，Flume 采集这个文件推到 **共享** Kafka topic `track-raw`，下游才消费。

dining-api 和 crowd-api 之间主要通过 `events.log` 解耦：A 写文件，Flume 采集，Kafka 缓冲。但 serving 场景下 dining-api 也会通过 HTTP 调 crowd-api 取广告/推荐（`CrowdHeaderPropagator` 负责透传 `X-Student-Id` 和后端 header），所以两者并非“完全不直接调用”。

**输入**

```
scripts/data-generator/profiles.yml      行为参数（用户数 / 天数 / 并发 / QPS）
scripts/data-generator/seed/             种子
  ├── restaurants/    连锁 + 独立餐厅
  ├── dishes/         13 种菜系菜品
  ├── geo/            城市/区县/菜系亲和度
  ├── users/          百家姓/常用名/号段
  └── behavior/       用餐时段权重 + 马尔可夫旅程模板
```

**输出**

```
MySQL  db_course_dining                 业务表（共享，所有人读同一份）
         t_user / t_restaurant / t_menu_item /
         t_menu_category / t_menu_sku / t_order / t_order_item /
         t_id_mapping / t_track_event
MySQL  db_course_crowd_<id>              广告侧表（你的计算结果）
         t_advertiser / t_ad_campaign
Kafka  track-raw   (16 分区，共享)        埋点事件流
```

几个核对源码得出的关键事实：

- 数据生成器入口是 `scripts/data-generator/master-coordinator.js`，由 `--profile / --mode / --api-base` 控制。`workers / max_qps / batch_size / days` 不是 CLI flag，而是写在 `profiles.yml` 里——要调并发就改 profile。
- 装载器是 `inject-data.js`，它直接用 `mysql2` 批量 INSERT，不走中间 SQL 文件；`generate-seed-sql.js` 是另一条路径，把种子文件转成 `seed_sql/*.sql` 备用（产出 `t_restaurant / t_menu_item / t_menu_category / t_menu_sku / t_advertiser / t_ad_campaign` 六张表的 INSERT）。学生只跑 workflow，不碰这两个脚本。
- Worker 类就叫 `Worker`（在 `worker.js` 里），默认 `mode='http'`，用 axios 批量 POST 到 `/api/v1/track/batch`；只有 `playwright` 模式才启动无头浏览器回放。
- 埋点落盘：dining-api 通过 `@TrackEventLog` AOP 切面（`TrackEventLogAspect`）+ Logback 写 `/var/log/db-course/track/events.log`。用 `FixedWindowRollingPolicy + SizeBasedTriggeringPolicy 64MB` 滚动，既控制单文件大小，也让 Flume 的按文件采集有稳定的归档文件可读。
- Flume 有两套配置：**K8s 部署**用 `deploy/helm/db-course/templates/tenant/dining-api.yaml` 里的 `TAILDIR`，直接跟踪活跃的 `events.log`；**本地 Docker Compose** 用 `config/flume-track.conf` 的 `Spooldir`，监控 `track/` 目录下的归档文件。两者都是 File Channel → Kafka Sink，标准部署写共享 `track-raw`。
  > 已知差异：Helm 的 `db-course.kafkaTopic` helper 仍按 `track-raw-{{ tenant.id }}` 拼；如果启用 tenant 层（`tenant.id` 非空），Flume 会写到按学生 topic，与标准全公用部署的共享 `track-raw` 不一致。标准教学环境不启用 tenant 层，以 orchestrate 的共享 topic 为准。
- Kafka topic `track-raw`（`config/kafka-setup.sh`）：16 分区，RF=1，保留 7 天，对应 Flink 并行度 16；`track-clean` 为 8 分区。所有学生共享这两个 topic，靠消费组 `flink-track-etl-<id>` 隔离。

---

## 数据链路

```mermaid
flowchart LR
    P["profiles.yml<br/>+ seed/"] --> G["data-generator<br/>master-coordinator.js"]
    G -->|"HTTP POST<br/>/api/v1/track/batch"| D["dining-api"]
    D -->|"mysql2 / JPA"| M["MySQL<br/>db_course_dining（共享）"]
    D -->|"@TrackEventLog AOP<br/>+ Logback"| L["events.log<br/>/var/log/db-course/track/"]
    L -->|"TAILDIR（部署）<br/>Spooldir（本地）"| F["Flume sidecar"]
    F -->|"File Channel<br/>→ Kafka Sink"| K["Kafka<br/>track-raw（共享）16 分区"]
```

| 环节 | 角色 | 关键参数 |
|------|------|---------|
| data-generator | 生成用户旅程、按 QPS 限速回放 | `--profile`（用户数/天数/QPS 在 yml 里） |
| dining-api | 接收埋点 → 落 MySQL + 写 events.log | `@TrackEventLog` 切面、`TRACK_LOGGER` |
| events.log | A/B 系统的主要日志耦合点（serving 另有 HTTP 调用） | FixedWindow + 64MB 滚动 |
| Flume sidecar | 采集日志 → Kafka | TAILDIR（部署）/ Spooldir（本地）+ File Channel + Kafka Sink |
| Kafka `track-raw` | 解耦缓冲，下游 Flink 消费（共享） | 16 分区，保留 7 天 |

---

## 任务 1：读懂一条 TrackEvent

学生不部署、不打包。在跑实验 3 之前，先看清一条埋点事件长什么样。

下面是 TrackEvent 在 Kafka 上的真实 JSON 形态（21 字段，与 `db-course-common` 的 `TrackEvent.java` 一一对应，`@JsonNaming(SnakeCaseStrategy)` 把驼峰自动转下划线）：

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
| 归因（4） | `referrer` / `utm_source` / `utm_medium` / `utm_campaign` |
| 网络（2） | `ip` / `user_agent` |
| 扩展（1） | `extra_data`（JSON 字符串，放任意附加字段） |

严格 21 字段清单见 `db-course-common/.../TrackEvent.java`——实验 3 的 Flink 作业会用 `TrackEventDeserializationSchema` 把上面这行 JSON 反序列化成 `TrackEvent` 对象。

思考一下：脏数据为什么是"跳过"而不是"抛异常"？如果改成抛异常，Flink 作业会怎样？这和 exactly-once / at-least-once 语义有什么关系？答案在实验 3 揭晓。

---

## 任务 2：profile 对数据规模的影响

打开 `scripts/data-generator/profiles.yml`，对照下表填空（不要改文件，在笔记里答）：

| profile | total_users | days | workers | max_qps | 粗估单次运行事件量级 |
|---------|-------------|------|---------|---------|---------------------|
| demo | 1,000 | 3 | 1 | 5 | 千 ~ 万 |
| lab | 500,000 | 7 | 4 | 500 | ____________ |
| inject | 1,000,000 | 30 | 8 | 5,000 | ____________ |
| production | 10,000,000 | 30 | 16 | 10,000 | ____________ |
| full_day | 50,000,000 | 1 | 16 | 10,000 | ____________ |

单用户日均事件数服从幂律（头部 1% 用户 85 次/天，尾部 80% 用户仅 1.4 次/天），所以"事件量 ≈ 用户数 × 天数 × 加权日均事件数"。量级估算即可。

填完对照下表（数量级对得上就行）：

| profile | 用户数 × 天数 | 大致事件量级 | 说明 |
|---------|--------------|-------------|------|
| `demo` | 1k × 3 | 千级（~10³） | 演示/调试，单机几秒跑完，主要看链路通不通 |
| `lab` | 50 万 × 7 | 百万级（~10⁶） | 课堂默认 profile，能撑起 HBase/MySQL 延迟差异 |
| `inject` | 100 万 × 30 | 亿级（~10⁸，Kafka 侧） | 压测 Kafka 吞吐 + Flume 采集，QPS=5000 会触发背压 |
| `production` | 1000 万 × 30 | 十亿级（~10⁹） | 模拟生产规模，单机跑不完，仅供观察 DS 任务分布 |
| `full_day` | 5000 万 × 1 | 单日千万级（~10⁷） | 短时间高并发灌入单日数据，验证 Flink 实时落盘 |

关注两个跨数量级跃迁：① `demo → lab`（千→百万，HBase/MySQL 延迟差开始显现）；② `lab → inject`（百万→亿，Kafka 分区与 Flink 并行度开始成为瓶颈）。这两个拐点是后续实验要量化对比的地方。

---

## 参考实现

本实验不需要写管道 job（数据生成器是 Node.js 脚本，不是大数据 job）。好奇的话对照下面几个文件读：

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

## 运行与验证

学生环境已预部署：dining-api / Flume sidecar / Kafka / MySQL 都在跑，data-generator 脚本由 CI 打包并注册到 DolphinScheduler。学生只需要在 DS 里运行 workflow。

### 在 DolphinScheduler 运行 workflow

1. 打开 DolphinScheduler：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，登录学生账号，进入项目 `db-course-<你的学号>`。
2. 找到 `data-generator` workflow（CI 已注册）。当前 orchestrate 创建的任务节点是：
   - `run_data_generator`：调用 `inject-data.js` / `master-coordinator.js`，把种子数据 + 批量用户/订单灌进 MySQL，并向 dining-api 回放行为事件。
   - `verify_generated_data`：校验生成结果（表行数、Kafka 是否有新消息等）。
3. 选参数（典型：先 `profile=demo` 跑通，再切 `lab`），点运行，在 DAG 视图里观察任务状态和日志。

不要在本机 `node master-coordinator.js`——数据生成器跑在 DS worker 上，直接连公用基础设施。

### 验证 MySQL 业务表

```bash
mysql -h mysql-svc.bigdata-infra-mxk.svc.sspu.local -uroot -p<pwd> db_course_dining

SELECT COUNT(*) FROM t_restaurant;
SELECT COUNT(*) FROM t_menu_item;
SELECT COUNT(*) FROM t_order;

-- 看一条真实订单（验证"真实感"——餐厅名、菜品名应是中文）
SELECT o.order_id, o.actual_amount, o.status, r.name AS restaurant, o.create_time
FROM t_order o JOIN t_restaurant r USING(restaurant_id)
ORDER BY o.create_time DESC LIMIT 3;
```

### 验证埋点 → Kafka 链路

```bash
# ① 看埋点日志文件（一行一条 JSON，dining-api 写出来的）
tail -n 2 /var/log/db-course/track/events.log

# ② 直接消费 Kafka，确认 Flume 把日志推了过来
kafka-console-consumer.sh \
  --bootstrap-server kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw \
  --max-messages 3 --timeout-ms 10000
```

两条命令看到的 JSON 内容应该一致（差几个 event_id 正常，消费和落盘有微秒级时间差）。这样就完成了从浏览器到 Kafka 的端到端验证。

如果 ② 消费不到：先确认 ① 有新行写入；再确认 Flume sidecar 容器在跑（日志在 `/var/log/flume/`）；最后确认 topic 是共享的 `track-raw`（不带学号后缀），并确认消费组没有从 `latest` 开始跳过旧消息。

---

## 思考

1. **幂律的代价**：`profiles.yml` 里 `lab` profile 的 `max_qps=500`，但头部 1% 用户一天能产生 85 个事件。如果 50 万用户同时活跃，QPS 上限会成为瓶颈吗？瓶颈会表现在哪里（dining-api / Flume / Kafka）？
2. **解耦的代价**：dining-api 把埋点写文件再交给 Flume，而不是直接 `producer.send()` 到 Kafka。这种日志解耦换来了什么、付出了什么？（考虑 dining-api 重启、Kafka 抖动、可观测性。）
3. **滚动策略的选择**：Logback 用 `FixedWindowRollingPolicy + SizeBasedTriggeringPolicy 64MB`，而不是按时间每分钟滚动。为什么？（Flume 的 TAILDIR/Spooldir 都是按文件采集，文件数太多、单文件太小会怎样？）
4. **profile 切换**：从 `demo` 切到 `lab`，数据量跨 3 个数量级。后续实验里，哪些后端（HBase / MySQL / Neo4j）会最先感受到压力？

---

下一步：[实验 3 · 实时管道（Flink ETL）](03-flink-consumer.md)，消费共享的 `track-raw` 这条 Kafka 流，做清洗、富化、落 HDFS / Redis / MySQL。
