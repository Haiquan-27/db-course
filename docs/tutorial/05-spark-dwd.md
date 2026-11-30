# 实验 5 · Spark DWD 明细层

ODS 是"贴源"：数据集里有什么就存什么，列名不改、类型不改、重复的行也一行不少。
DWD（Data Warehouse Detail，明细层）是第一次**做判断**的地方：两腿的数据在这里合成一张
事实表，重复上报的事件在这里去掉，该是时间的列在这里变成时间，该是布尔标记的列在这里
由业务口径算出来。这一层做完，下游所有层都不再需要关心"这条数据从哪来、可不可信"。

这一层还负责把数据集的两个缺陷**算出来**：匿名会话按设备补回 `user_id`（`dwd_id_map`），
并派生 `login` / `order` 两类事件 —— 所以下游看到的是一张"事件齐全、身份归一"的明细表。

本实验的对象是 `db-course-spark/src/main/scala/com/db/course/spark/DwdBuildJob.scala`。

数据走向：

```mermaid
flowchart LR
    ODS1["ods.events<br/>批腿 · ORC · dt 分区<br/>权威副本"]
    ODS2["ods.track_stream<br/>实时腿 · Parquet · dt 分区<br/>当天增量"]
    IMAP["dwd.dwd_id_map<br/>id-map stage 建<br/>设备 → 用户映射"]
    DWDB["DwdBuildJob"]
    subgraph DWD["dwd.*"]
        direction TB
        DIM["维表快照<br/>dwd_user / dwd_restaurant / dwd_menu_item"]
        FACT["事实表<br/>dwd_event（含派生 login/order）<br/>dwd_order / dwd_order_item<br/>dwd_review / dwd_ad_event"]
        FUN["漏斗事实<br/>dwd_funnel_step"]
    end
    ODS1 --> DWDB
    ODS2 --> DWDB
    IMAP --> DWDB
    DWDB --> DWD
```

> 分层职责的全局视角见 [数据流全景](../architecture/data-flow.md)。ODS 层本身见
> [实验 4](./04-spark-ods.md)，实时腿的写入见 [实验 3](./03-flink-consumer.md)。

---

## 你要做什么

DWD 的输入是 ODS 的两张会分区的表（外加 `id-map` stage 建的 `dwd_id_map`），输出是九张
`dwd.*` 表。作业已经写好了，你的任务是：

1. 读懂**身份归一**：`COALESCE(NULLIF(user_id,''), 映射.user_id)` 按设备补回用户，
   以及 `is_anonymous` 为什么仍按原始 `user_id` 算（补回来的行为什么"有 id 但仍标匿名"）。
2. 读懂**两腿合并**的那段 SQL（`buildEvent`）：为什么是"批腿赢"，`_prio` 和 `event_time`
   两个排序键各防什么。
3. 读懂**派生事件**：`(user_id, dt)` → `login`、订单 → `order` 的 `event_id` 规则，
   以及为什么这两类事件必须放在这一层（而不是 DWS / ADS）。
4. 逐张读维表的衍生列（`buildUser` / `buildRestaurant` / `buildMenuItem`），说出每个
   `CASE WHEN` 对应的业务口径。
5. 读懂 `buildFunnel`：第 2 步"登录"为什么读的是派生的 `login` 事件，
   为什么这一层存的是 `MIN(ts)` 而不是一个布尔标记。
6. 跑一次作业，用作业自己打印的计数和一段 SQL 验证结果。

运行入口是 `scripts/jobs/run-stage.sh`（批处理不由调度平台驱动，见
[数据流全景](../architecture/data-flow.md) 的"时效与调度"一节）：

```bash
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-7 --dt-to today-1
```

参数（全部来自 `DwdBuildJob.main`）：

| 参数 | 默认 | 作用 |
|---|---|---|
| `--dt-to` | 必填 | 窗口右端（含），UTC 日期 |
| `--dt-from` | `= --dt-to` | 窗口左端（含） |
| `--tables` | 全部 | 只建这几张：`user,restaurant,menu_item,event,order,order_item,review,ad_event,funnel` |
| `--skip-dims` | 关 | 维表已在库、本次不想重刷 |
| `--ods-db` / `--dwd-db` | `ods` / `dwd` | 库名 |
| `--mysql-url` 等 | 空 | 给了才把三张维表同步到 MySQL，见下 |

**建表顺序 = 依赖顺序**：`event` 要 join `dwd_user` / `dwd_restaurant`，`funnel` 要读
`dwd_user` / `dwd_event` / `dwd_order`，`order_item` 要 join `dwd_order`。所以单跑某几张时
先看 `requireTable` 的报错提示：

```
dwd.dwd_user 不存在 —— 先跑 --tables user（或去掉 --skip-dims）
```

这些报错不是麻烦，是省时间：顺序错了如果安静地跑下去，你会得到一张 join 不上任何维表、
富化列全为 NULL 的表，而且它看起来完全正常。

---

## 两腿为什么必须在 DWD 合、而不是各留一张表

两条腿按 `event_id` **天然重叠**：回放器重放的那一天，批腿里早就有了（批腿是全量权威副本）。
两个选择摆在面前：

- **各留一张表**（`dwd_event_batch` / `dwd_event_realtime`）：下游每张报表都要自己 union
  一次、自己去重一次，而且每个人的去重规则还不一样。
- **在 DWD 合一次**：下游只见一张 `dwd_event`，去重规则只有一处、只有一种。

合成规则是明确的`谁是事实来源`：

| 腿 | 来源 | `_prio` | `event_source` |
|---|---|---|---|
| 批腿 | `ods.events`（ORC，数据集重写而来） | 0 | `batch` |
| 实时腿 | `ods.track_stream`（Flink 直写） | 1 | `realtime` |

两腿在合并**之前**先各做一次**身份归一**（规则见下一节）：批腿 join `dwd_id_map`，
实时腿直接用 Flink 已经查好的 `user_id_mapped` —— 同一份规则，两处物化。

去重的全部逻辑就是这一小段（`buildEvent`）：

```sql
SELECT event_id, event_name, ... , dt FROM (
  SELECT b.*, row_number() OVER (PARTITION BY event_id ORDER BY _prio, event_time) AS rn
  FROM ( 批腿 UNION ALL 实时腿 ) b
) x
WHERE rn = 1
  AND event_id IS NOT NULL AND event_id <> ''
  AND event_name IS NOT NULL AND trim(event_name) <> ''
```

三个细节都值得停下来想：

- **`ORDER BY _prio, event_time`**：同 `event_id` 时 `_prio` 小的先留 ⇒ **批腿赢**。
  这不只是"更权威"的偏好 —— 反过来（实时腿赢）会让已经补过的历史被半截实时数据覆盖，
  而覆盖之后两个来源单独看都"正常"。
- **第二个排序键 `event_time` 是给同来源内部用的**：同一个 `event_id` 在批腿里就是
  **[重复上报](../architecture/data-flow.md)**（数据集本身约 0.3% 的事件重复）。没有第二个键，
  `row_number` 在并列时按输入行序切，同一份输入跑两次可能留下不同的那一行 ——
  表现为 `dt` 分区"抖动"，前后两次结果没法对比。
- **两个非空过滤**：主键空或事件名空（trim 后）的行直接丢。空 `event_id` 无从去重，
  空 `event_name` 无从分类，留着只会污染下游每一个 `GROUP BY event_name`。

### `event_source`：出问题时能一眼看出是哪条腿

`dwd_event` 比 ODS 多了一列 `event_source`（`batch` / `realtime`）。它存在的理由是：
`user_city` / `user_gender` / `user_price_level` / `register_channel` / `restaurant_cuisine`
这 5 个富化列**有两条生产路径** ——

| 腿 | 富化列怎么来 |
|---|---|
| 批腿 | 本作业 `LEFT JOIN dwd_user` / `dwd_restaurant` 补 |
| 实时腿 | Flink 作业现查 HBase 的 `dim:user` / `dim:restaurant` 盖上去 |

同样是 `user_city`，一边是 Spark join 出来的、一边是 Flink HBase Get 出来的。
如果某个城市的富化列整体为空，`event_source` 能立刻把范围缩到一半：是 HBase 维表没跑
（只有实时腿空），还是维表快照缺了这批用户（只有批腿空）。

### 实时腿必须先 `MSCK REPAIR TABLE`

`ods.track_stream` 是**外表**：Flink 把新分区目录写到对象存储之后，Hive metastore 并不知道
多了一个 `dt=`。不 repair，`WHERE dt='...'` 会**安静地读到 0 行** —— "实时腿明明在跑、
DWD 里就是没有"是最难查的一类，因为两边单独看都正常。所以构建 `event` 之前先刷一次：

```scala
if (want.contains("event") && spark.catalog.tableExists(s"$odsDb.track_stream")) {
  spark.sql(s"MSCK REPAIR TABLE $odsDb.track_stream")
}
```

实时腿不存在时作业不会失败，只在日志里说一句 `track_stream 不存在，本次只合并批腿`，
并把这句话写进统计表的 summary —— 补历史时不需要实时腿，但事后要能看出"这次没带它"。

### 时区一致性检查

合并完之后有一句单独的数：

```scala
val mismatch = spark.sql("SELECT COUNT(*) FROM __ev_dedup WHERE to_date(event_time) <> dt")
```

非 0 就在日志里报一声。`to_date(event_time)` 与分区 `dt` 本该永远相等（事件时间落在哪一天，
分区就是哪一天）。一旦不等，说明回放器或 Kafka 的 bucket assigner 时区口径漂了 ——
这正是"所有下游指标整体偏 8 小时"这类错误的唯一入口，值得每次报一声。

---

## 身份归一与派生事件：把数据集的缺陷算出来

两个缺陷在 ODS 里是**原样保留**的（ODS 是数据集原貌，不假装有 login），修复发生在 DWD：

| 缺陷 | 怎么补 | 补完的样子 |
|---|---|---|
| 约 15% 的事件 `user_id` 为空 | 按 `device_id` join `dwd.dwd_id_map`（`id-map` stage 建：每台设备取窗口内**最近一次**带 `user_id` 的会话），`COALESCE(NULLIF(user_id,''), 映射.user_id)` | 匿名事件归到人；批窗口里从没登录过的设备才保持匿名 |
| 数据集没有 `login` 事件 | 从**去重后**的 `__ev_dedup` 派生：每个 `(user_id, dt)` 一条，条件是当天有会话（`session_id` 非空）—— 与原来的 DAU 口径逐字相同 | `event_name='login'`，`event_id = login:<user_id>:<dt>`；`uv(login) ≡ dau` |
| 购买不在事件流里 | 从 `dwd_order` 派生：每个订单一条 | `event_name='order'`，`event_id = order:<order_id>` |

三个设计点：

- **`is_anonymous` 仍按原始 `user_id` 算**。补回来的行 `user_id` 有值但 `is_anonymous=true` ——
  这不是矛盾，是审计信息：数一下"`is_anonymous=true AND user_id<>''`"就知道补回了多少行。
- **派生事件的 `event_id` 是确定性的**：`login:<user_id>:<dt>` / `order:<order_id>`。
  同一个 `dt` 重跑得到完全相同的 id（`INSERT OVERWRITE` 幂等）；回放器从 orders 派生的
  `order` 事件也写 `order:<order_id>`，两腿在 `event_id` 去重时自然收敛，批腿优先。
  两类派生事件的 id 空间与原生事件不重叠，所以**不需要再排一次全量去重**。
- **放在 DWD 而不是 DWS/ADS**：login 依赖"当天跨全部事件才有会话"，order 依赖另一张源表
  `dwd_order`；放在明细层，事件分析、漏斗、DWS 的 12 类计数全都直接受益，不用每处各派生一遍。

实时腿里被剔掉的 `event_name = 'order'` 行值得单独说：回放器把订单派生成 `order` 事件送进
Kafka，但 DWD 用的是 `dwd_order` 派生的那份（批腿权威）。实时腿的 order 行在合并时过滤掉，
两边的 id 空间保持不重叠 —— 换来的是一次全量去重的省掉。

> 全局最近一次的时间语义是**批维表的简化**：早期事件会用到"之后"才发生的登录信息；
> 同一台设备换人登录，会被归到最近那个人。这两点在课上要作为取舍讲，不要当成真值。

---

## 维表：衍生列和快照

三张维表是 `writeSnapshot` 写的：建壳 → `INSERT OVERWRITE` → 数一遍行数。
它们是**全量快照，不分区**（一个用户一行，一年内的属性变化不做 SCD）。

### `dwd_user`

| 衍生列 | 口径 | 为什么要在这里算 |
|---|---|---|
| `age_band` | `2026 - birth_year` 分桶：`<18` / `18-24` / `25-34` / `35-44` / `45-54` / `55+`，`birth_year` 为空 → `未知` | 参考年**固定 2026**（数据集结束年），不用 `now()`。用当前年会让同一天跑两次得到不同分桶，历史报表再也解释不清 |
| `register_dt` | `to_date(register_time)` | 后面所有"窗口内新增用户"的口径都用它，比每次写 `to_date()` 便宜且一致 |
| `is_anonymous` | `COALESCE(is_anonymous, false)` | 见下面的警告 |

> **两个 anonymous 含义不同。** 维表里的 `is_anonymous` 是"**游客账号**"（注册了但没绑手机）；
> 事件里的匿名是 `user_id` 为空。两个字段都叫 anonymous，但一个说的是账号属性，一个说的是
> **这条事件有没有登录用户**。混着用会把"游客账号的行为"和"未登录的行为"当成一件事。

### `dwd_restaurant` 与 `dwd_menu_item`

- `price_band`：由 `price_level` 1..5 转成可读档位 ——
  `人均30以下` / `30-60` / `60-100` / `100-200` / `200以上`，其余 `未知`。
  前端要按它排序，所以它是文本标签而不是数字（数字会被当成"第 3 档"直接排）。
- `is_chain` / `is_signature` / `is_available`：全部 `COALESCE(..., false)` / `(..., true)`，
  把 NULL 变成确定的布尔值 —— 下游 `WHERE is_available` 不会因为 NULL 而悄悄筛掉行。
- `discount_rate`：`(original_price - price) / original_price`，而
  **`original_price` 为空或 0 时给 `0.0` 而不是 NULL**。前端要按折扣排序，NULL 会沉到最底下，
  看起来像"没有折扣的菜不存在"。

### 维表顺手同步到 MySQL（可选）

给了 `--mysql-url` 时，三张维表还会 `TRUNCATE` + append 进 MySQL 的
`dim_user` / `dim_restaurant` / `dim_menu_item`。注意两点：

- 用 `TRUNCATE + append`，**不用** `df.write.mode("overwrite")` —— 后者的 JDBC 实现是
  DROP TABLE + CREATE TABLE，会把 `files/schema/analytics.sql` 里那份带索引、带 COMMENT 的
  DDL 换成 Spark 按 DataFrame 推出来的版本。表还在、数据也对，只是索引没了，下一个查询慢十倍，
  而且没人会想到是同步作业干的（这个坑在 [实验 7](./07-spark-ads.md) 还会再讲一次）。
- MySQL 是"快路径"，它挂了**不该让权威副本（Hive）的构建失败**：同步失败只记一条 note，
  作业照常成功。

---

## 事实表：把口径钉死在这里

### `dwd_order`：支付口径不看 `status`

```sql
(pay_time IS NOT NULL)     AS is_paid,
(cancel_time IS NOT NULL)  AS is_cancelled,
(refund_time IS NOT NULL)  AS is_refunded,
CASE WHEN pay_time IS NULL THEN NULL
     ELSE CAST(unix_timestamp(pay_time) - unix_timestamp(create_time) AS INT) END AS pay_latency_sec
```

数据集里 `status` 有 `pending/paid/cooking/delivering/completed/cancelled/refunded` 七种。
"付过款没有"和"这单现在走到哪一步了"是两件事：已完成、配送中、乃至已退款的单，`pay_time`
都非空。**用 `status = 'paid'` 当支付口径会漏掉绝大多数已完成订单** —— 这是最典型的
"看着也像对"的口径错误，所以整个数仓里"付过款没有"只有 `is_paid` 一个定义。

`pay_latency_sec`（下单到付款的秒数）回答的是"犹豫多久才付"，未支付时给 NULL 而不是 0 ——
0 秒和"没付款"在均值里是完全不同的两回事。

### `dwd_order_item`：dt 只能从父订单借

`order_items` 这张表**自己没有时间列**，所以 `dt` 来自父订单的 `create_time`（join
`dwd_order`）。这也是它必须和 `order` 同一次构建的原因：单独跑它就得扫全量 1.48 亿行订单行
做 join。作业里写死了这个依赖（`requireTable("dwd_order", ...)`）。

### `dwd_review`

只加一列 `has_reply = (reply_time IS NOT NULL)`。约 60% 的评价没有商家回复，
"有没有回复"是后面算"商家响应率"的分母基础。

### `dwd_ad_event`：曝光 ∪ 点击，合成一张表

曝光 11.6 亿行 vs 点击 3,192 万行，差三个数量级。合成一张带 `is_click` 的表之后，
CTR 就是"分子是 `is_click`，分母是全部行"的一次聚合：

```sql
SELECT SUM(CASE WHEN is_click THEN 1 ELSE 0 END) / COUNT(*) AS ctr
FROM dwd.dwd_ad_event
WHERE dt = DATE'2026-11-25'
```

合成一张表的理由不是省事，是**不容易把分母写错**：分两张表算 CTR，每次都要 join 曝光和点击，
而"拿点击数当分母"是这份数据上最常见的错误（算出来的 CTR 接近 100%，看着还挺合理）。
曝光行没有坐标和花费，所以 `click_x/click_y/viewport_*/cost` 在曝光行里是 NULL，
以 `is_click` 区分两种行；`event_id` 对曝光取 `impression_id`、对点击取 `click_id`。

---

## 漏斗的关键：`dwd_funnel_step`

这是一张只有四列 + 分区列的小表：

```
user_id STRING, step_no TINYINT, step_name STRING, first_ts TIMESTAMP
PARTITIONED BY (dt DATE)
```

五步的口径（在源码注释里写死；第 2 步读的是上一节**派生**的 `login` 事件）：

| step_no | step_name | 口径 | 来源表 |
|---:|---|---|---|
| 1 | 注册 | `users.register_time` 落在当天 | `dwd_user.register_time` |
| 2 | 登录 | **派生的 `login` 事件**（判据 = 当天有会话，`session_id` 非空） | `dwd_event` |
| 3 | 浏览 | `event_name = 'page_view'` | `dwd_event` |
| 4 | 下单 | `orders.create_time` 落在当天 | `dwd_order.create_time` |
| 5 | 支付 | `orders.pay_time` 非空 | `dwd_order` |

每步都是 `GROUP BY user_id, dt` 取 `MIN(ts)`：

```sql
SELECT user_id, CAST(2 AS TINYINT) AS step_no, '登录' AS step_name,
       MIN(event_time) AS first_ts, dt
FROM dwd.dwd_event
WHERE dt BETWEEN DATE'...' AND DATE'...'
  AND event_name = 'login'
GROUP BY user_id, dt
```

### 为什么存"最早完成时间"而不是"是否发生过"

如果只需要回答"今天有多少人下过单"，一个布尔标记就够了。但漏斗要回答的是另外三个问题：

1. **顺序**：用户是先浏览还是先下单？（有 `first_ts` 才能比较步骤之间的时间先后）
2. **归属**：一次窗口漏斗（7 日 / 30 日）要判断"这 7 天里第一次下单是哪一天、哪一刻"，
   没有时间戳就只知道自己"这 7 天内有下单"，不知道是哪天。
3. **时长**："注册后多久下的第一单" —— 这是 `first_ts(下单) - first_ts(注册)`，
   只有存了时间才算得出来。

用一个布尔标记，这三个问题全部回答不了，而且补不回来：事实层没有的信息，下游再怎么聚合也变不出来。

### 单调性在这一层**不**保证

`step_no = 5`（支付）的用户未必出现在 `step_no = 4`（下单）里 —— DWD 只记"这个人在这一天
完成了这一步"，**不做链式过滤**。真正的漏斗口径（逐级取交集 `S_k = S_{k-1} ∩ T_k`）
放在 [实验 7 的 ADS 层](./07-spark-ads.md)：

> DWD 只记事实，"漏斗"是分析口径，口径会变（要不要按顺序、窗口多长），事实不会。
> 把口径焊死在明细层，下次换口径就得重跑明细。

作业跑完会把各步的去重用户数打出来（`1注册=…  2登录=…`）。第一次看到"注册 > 登录"
不要惊讶 —— 这正是这份数据的样子（先注册、隔周才回来），也正是第 0 天必须取首次活跃日
而不是注册日的原因（见 [实验 6](./06-spark-dws.md) 的留存矩阵）。

---

## 分区与 UTC

| 约定 | 谁保证的 | 不这么做会怎样 |
|---|---|---|
| 全程 UTC | `SparkSupport.session` 里 `spark.sql.session.timeZone=UTC` | 容器时区是 Asia/Shanghai 时，所有 `dt` 分区整体偏 8 小时 |
| 单日补数不抹掉其它天 | `spark.sql.sources.partitionOverwriteMode=dynamic` | 默认的 static 语义是"覆盖整张表"，补一天会删掉另外 364 天 |
| 表壳、列名不漂移 | `SparkSupport.ensureTable` 建完核对列名与顺序 | `INSERT ... SELECT` 是按**位置**匹配的，漂移一列不报错，只是数字全错 |

`dt` 一律是 **UTC 日期**，`--dt-from/--dt-to` 也按 UTC 解释。批处理默认窗口是
`[yesterday, yesterday]` —— 整条链路的目标时效是 T+1。

---

## 怎么验证

### 1. 看作业自己打印的计数

作业在日志里会打三行关键信息：

```
[DwdBuildJob]   批腿 4635674 行 → dwd_event 4635671 行（去重 + 合并实时腿后）
[DwdBuildJob]   batch=4635671  realtime=0
[DwdBuildJob]   dwd_funnel_step 12345678 行；各步去重用户数：…
```

- `批腿 N 行 → dwd_event M 行`：去重让两腿重叠的行收敛，但**派生事件会让行数上浮**
  （每用户每天一条 `login` + 每单一条 `order`），所以 `M` 略大于 `N` 是正常的；
  若 `M` 大幅小于 `N`，先看是不是把 `event_name` 过滤多了一列。
- `batch=… realtime=…`：没开回放器时 `realtime=0` 是正常的；开了回放器而 `realtime` 还是 0，
  去看是不是忘了 `MSCK REPAIR`（日志里会有一行 `MSCK REPAIR TABLE …`）。
- 日志里如果出现 `!!! N 条事件的 to_date(event_time) 与分区 dt 不一致`，停下先查时区口径。

### 2. 用只读 SQL 控制台点数

所有 `dwd.*` 都在 SQL 控制台的库白名单里。控制台的护栏（只允许 SELECT、库名必须是
`库.表`、没写 LIMIT 会补上）在服务端强制，见 [实验 8](./08-query-service.md)。

```bash
# 一天的事件数，以及两条腿各贡献多少
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT event_source, count(*) AS cnt FROM dwd.dwd_event WHERE dt = DATE'2026-11-25' GROUP BY event_source"
```

```bash
# 漏斗各步人数：应当沿 step_no 单调不增（这里的 users 是各步独立去重，仅作参考）
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT step_no, step_name, count(*) AS users FROM dwd.dwd_funnel_step WHERE dt = DATE'2026-11-25' GROUP BY step_no, step_name ORDER BY step_no"
```

```bash
# 支付口径：is_paid 与 status 不是一回事，差多少
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT status, count(*) AS cnt, sum(CASE WHEN is_paid THEN 1 ELSE 0 END) AS paid FROM dwd.dwd_order WHERE dt = DATE'2026-11-25' GROUP BY status ORDER BY cnt DESC"
```

最后这条查询值得逐行看：`completed` 那一行的 `paid` 应当等于 `cnt`，而 `paid` 这个
`status` 值的行数远小于全部 `paid=1` 的行数 —— 这就是"用 status 当支付口径会漏掉大多数
已完成订单"的实证。

### 3. 补一天不会动别的天

```bash
bash scripts/jobs/run-stage.sh dwd-build --dt-from 2026-11-01 --dt-to 2026-11-01
```

跑完再去数 2026-11-25 那天的行数，应当和补数之前**一位不差**。

---

## 观察与思考

1. `ORDER BY _prio, event_time` 里，如果把 `_prio` 去掉、只按 `event_time` 排序，会出现什么？
   （提示：同一次事件在两腿里的 `event_time` 是不是同一个值？）
2. 第 2 步（登录）读的是派生的 `event_name = 'login'`，而不是 `session_id` 非空。
   这两种写法今天数字一样，为什么前者更该放在 DWD？如果数据集明天真的自带 `login` 事件，
   派生规则要改哪里，下游 [ADS 的漏斗](./07-spark-ads.md) 要改吗？
3. 为什么维表快照用 `INSERT OVERWRITE` 全量重建，而事实表用 `INSERT OVERWRITE ... PARTITION (dt)`
   逐份建？如果事实表也全量重建，跑一次要多久？
4. `age_band` 的参考年为什么钉死在 2026，而不是 `year(current_date())`？
   除了"可重放"，还能举出一个它带来的好处吗？
5. `dwd_id_map` 给早期事件用了"之后才发生"的登录信息（全局最近一次）。如果改成"只用该事件
   之前的会话"，补回率会怎么变？这种批维表的简化适合在什么场景里被接受？

下一步：[实验 6 Spark DWS 汇总层](./06-spark-dws.md) —— 把这张明细表卷成用户 / 餐厅粒度的日宽表，
并算留存矩阵。
