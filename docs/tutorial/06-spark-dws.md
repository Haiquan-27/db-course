# 实验 6 · Spark DWS 汇总层

DWD 回答"某一刻发生了什么"，DWS（Data Warehouse Summary）回答"某个人、某个店，在这一天
是什么样"。它把事件级明细卷成**日粒度宽表**，再补两张用户级画像快照。

这一层的价值不在"少存了数据"（ORC 压缩后明细也没有大到放不下），而在**查询的形状**：
明细表上问"这个用户这个月的活跃天数"要扫他全部事件，宽表上这只是一个字段。
但也要看清楚它的代价 —— DWS 里每一行都是一次预计算，**只有"会被反复查"的维度才值得预计算**。

本实验的对象是 `db-course-spark/src/main/scala/com/db/course/spark/DwsBuildJob.scala`。

```mermaid
flowchart LR
    subgraph DWD["dwd.*（实验 5）"]
        E["dwd_event"]
        O["dwd_order"]
        I["dwd_order_item"]
        R["dwd_review"]
        U["dwd_user / dwd_restaurant"]
    end
    J["DwsBuildJob"]
    subgraph DWS["dws.*"]
        direction TB
        A["dws_user_daily<br/>一 (user, day) 一行 · 按 dt 分区"]
        B["dws_user_profile<br/>一 user 一行 · 全量快照"]
        C["dws_user_retention<br/>一 user 一行 · 全量快照"]
        D["dws_restaurant_daily<br/>一 (restaurant, day) 一行 · 按 dt 分区"]
    end
    E --> J
    O --> J
    I --> J
    R --> J
    U --> J
    J --> A
    J --> B
    J --> C
    J --> D
```

---

## 你要做什么

1. 读懂 **`dws_user_daily` 的六个视图**是怎么拼起来的，特别是"主键取并集"和
   "取众数"这两处。
2. 读懂 **`dws_user_profile` 的 RFM 分段**：为什么只在有已支付订单的用户里算分位数。
3. **能讲清楚留存矩阵的第 0 天为什么是"首次活跃日"而不是注册日** —— 这是本实验的重点。
4. 跑一次作业，用 SQL 自查留存矩阵和画像里的几个不变量。

```bash
bash scripts/jobs/run-stage.sh dws-build --dt-from today-30 --dt-to today-1
```

参数（来自 `DwsBuildJob.main`）：

| 参数 | 默认 | 作用 |
|---|---|---|
| `--dt-to` | 必填 | 窗口右端（含），UTC |
| `--dt-from` | `= --dt-to` | 窗口左端（含）。**画像与留存只统计这个窗口内** |
| `--as-of` | `= --dt-to` | 画像里 recency / RFM 的"参考日" |
| `--tables` | 全部 | `user_daily,user_profile,user_retention,restaurant_daily` |
| `--dwd-db` / `--dws-db` | `dwd` / `dws` | 库名 |

两个参数校验必须看得懂，它们防的是"安静地跑出一份错画像"：

```scala
require(!dtFrom.isAfter(dtTo), ...)
require(!asOf.isBefore(dtTo), "--as-of 早于 --dt-to（参考日不能在统计窗口结束之前）")
```

`--as-of` 早于 `--dt-to` 时，窗口后段仍然活跃的用户的 `recency_days` 会是**负数** ——
那不是"很活跃"，是口径自相矛盾。宁可作业失败让人把参数改对。

> **`--as-of` 绝不取 `current_date()`。** 画像明早重跑一次，参考日就变成明天，所有人的
> `recency_days` 集体 +1、RFM 的分位点整体平移，同一份输入两次跑出两份画像 ——
> 上个月的报告再也复现不出来。参考日必须来自参数：跑哪一天就是哪一天。

---

## 先讲一个反复出现的坑：临时视图不是物化结果

`dws_user_daily` 一个用户日表要引用事件视图**六次**（8 个事件计数、活跃小时、
设备 / 城市 / 省份三个众数视图、主键并集）。而 `createOrReplaceTempView` 只是给一段 SQL
起了个名字 —— 下面每个 `FROM __ud_ev` 都会**独立地重新规划、重新扫一遍 `dwd_event`**。
一个月的分区因此被从头读六遍。每个子查询单独看都"只读一次"，没有任何一处写错了。

所以作业里所有会被多次引用的视图都走 `cachedView`：

```scala
val df = c.spark.sql(sqlText).persist(StorageLevel.MEMORY_AND_DISK)
df.createOrReplaceTempView(view)
```

**为什么是 `MEMORY_AND_DISK` 而不是纯 `MEMORY`**：窗口是一个月时缓存装不下，纯 `MEMORY` 会按
LRU 把块丢掉，丢掉的块下次用到时**静默地重算**（Spark 会重新 scan 源表）—— 等于没缓存，
还多付了缓存管理的钱。落盘溢写至少保证只读一遍。

用完立刻 `unpersist()`（`buildUserDaily` 结尾的 `ev.unpersist(); ord.unpersist()`）：
几个 GB 的缓存块留着，会让下一张表的 shuffle 去抢内存，表现是"莫名其妙变慢"。

### 取众数：为什么不用"最后一次出现的值"

`buildModeView` 在 `(user_id, dt)` 上取某列出现次数最多的取值：

```sql
SELECT user_id, dt, `col` FROM (
  SELECT user_id, dt, `col`,
         row_number() OVER (PARTITION BY user_id, dt ORDER BY cnt DESC, `col` ASC) AS rn
  FROM (SELECT user_id, dt, `col`, COUNT(*) AS cnt FROM src WHERE ... GROUP BY user_id, dt, `col`) g
) m WHERE rn = 1
```

- **众数而不是"最后一次出现的值"**：这里要的是当天的**主导**属性，偶发的一两条事件不该翻盘。
  同一用户同一天完全可能出现在两个城市 / 两种设备（跨城下单、换机登录）。
- **并列时取字典序最小**（`ORDER BY cnt DESC, col ASC`）：不加这个 tie-break，
  Spark 每次运行给出的胜者可能不同，同一份输入跑两次得到两份不一样的 `dt` 分区 ——
  "补数前后对不上"就是这么来的。

---

## `dws_user_daily`：一 (user, day) 一行

| 分组 | 列 | 口径 |
|---|---|---|
| 事件计数 | `pv, click_cnt, scroll_cnt, search_cnt, filter_change_cnt, add_cart_cnt, form_submit_cnt, pay_event_cnt, refund_event_cnt, js_error_cnt, login_cnt, order_event_cnt` | **12 类**事件各自的次数：数据集的 10 个原生 `event_name`（`page_view / click / scroll / search / filter_change / add_to_cart / form_submit / pay / refund / js_error`）+ DWD 派生的 `login` / `order`（`login_cnt` / `order_event_cnt`）。**12 列齐全是有意的** —— ADS 的"事件次数"分布桶直接取 12 列之和，少一列那个桶就系统性偏低，而它的标签写的是"窗口内事件总数" |
| 订单 | `order_cnt, pay_cnt, refund_cnt, total_amount` | `pay_cnt` / `total_amount` 都只算 `is_paid` 的订单 |
| 会话 | `session_cnt` | `COUNT(DISTINCT session_id)`，空串按"没有会话"处理 |
| 时长 | `total_duration_ms` | `SUM(COALESCE(duration_ms, 0))` |
| 首末 | `first_event_time`, `last_event_time` | 当天事件的 `MIN` / `MAX` |
| 时段 | `active_hour`, `active_meal` | 事件最多的那个 UTC 小时，映射成 `早餐/午餐/晚餐/夜宵` |
| 属性 | `device_type`, `city`, `province` | 当天事件里的**众数** |

四处设计值得单独讲：

1. **主键取并集。** `__ud_key = 有事件的用户 ∪ 有订单的用户`。只有下单没有埋点
   （埋点丢包）的用户也必须出现在日表里，否则订单指标会凭空少一批人。
2. **空串 `session_id` 不算会话。**
   `COUNT(DISTINCT)` 会跳过 NULL，却会把 `''` 算成一个真实会话 —— 于是所有缺 `session_id`
   的埋点被并成同一个"超级会话"，会话数虚低。所以写成
   `COUNT(DISTINCT CASE WHEN session_id IS NULL OR session_id = '' THEN NULL ELSE session_id END)`。
3. **`active_meal` 的空值给 `未知`，不是 `夜宵`。**
   只有下单没有埋点的用户没有活跃小时。如果落到 `ELSE '夜宵'`，看板上会出现一片假的夜宵高峰。
   分档：`5-10 早餐`、`11-14 午餐`、`17-21 晚餐`，其余 `夜宵`，NULL 才是 `未知`。
4. **`device_type` / `city` / `province` 取的是事件发生地**（`dwd_event.city`），**不是注册地**
   （`user_city`）。日表回答"这天在哪儿活跃"，跨城出差当天就应记在出差地；注册地在画像表里
   另有其列。

**补不回身份的匿名事件**（DWD 用 `dwd_id_map` 补过一轮之后 `user_id` 仍为空）在这里被过滤掉，
而不是 union 出一个 `user_id = ''` 的假用户 —— 它们不是脏数据，属于另一个口径（匿名流量），
混进来会让"日活用户数"变成一个没有意义的数。补回来的那批有 `user_id`，已经正常进入了每一列。

> **为什么要凑齐 12 类而不是只留"业务事件"**：`filter_change` / `js_error` 看起来不像业务指标，
> 但少了它们，"事件次数"这个分布维度就不再是事件总数了；`login` / `order` 不数，
> 派生事件就白派生了。数据集的事件名全集以
> [数据字典](../dataset/DATA_DICTIONARY.md) 的 `event_name` 一行为准，派生事件的名字以
> [实验 5](./05-spark-dwd.md) 为准 —— 加字段时对着两处各数一遍。

---

## `dws_user_profile`：一 user 一行（全量快照）

画像的"底座"是用户快照 **LEFT JOIN** 三张聚合：

```sql
FROM dwd_user u
LEFT JOIN __up_ev  e ON u.user_id = e.user_id   -- 事件侧：活跃天数、首末活跃、事件数、会话数
LEFT JOIN __up_ord o ON u.user_id = o.user_id   -- 订单侧：订单数、已支付数、金额、退款数
LEFT JOIN __up_rev r ON u.user_id = r.user_id   -- 评价侧：评价数、平均分
```

**必须是 LEFT JOIN**：窗口内一条行为都没有的老用户也要留在画像里（订单数 0、`active_days` 0），
而不是被 INNER JOIN 悄悄删掉 —— 那会让"沉默用户有多少"这个问题无法回答。

### 几处刻意的 NULL

| 列 | 规则 | 为什么 |
|---|---|---|
| `avg_order_amount` | `paid_order_cnt = 0` 时给 **NULL**，不是 0 | 0 会被前端画成"客单价 0 元"，而事实是"没有样本"。两者在排序与均值里表现完全不同 |
| `recency_days` | `last_active_date` 为空时 NULL | 没有任何活跃日的人，谈不上"多久没来" |
| `avg_rating` | 没写过评价时 NULL | 同上 |

### RFM 分段：只在消费过的用户里算分位

```sql
CAST(ntile(5) OVER (ORDER BY recency_days DESC NULLS LAST, user_id ASC) AS INT) AS r_score,
CAST(ntile(5) OVER (ORDER BY freq_orders  ASC, user_id ASC) AS INT) AS f_score,
CAST(ntile(5) OVER (ORDER BY monetary     ASC, user_id ASC) AS INT) AS m_score
FROM __up_base WHERE paid_order_cnt > 0
```

- **`WHERE paid_order_cnt > 0`**：没有任何已支付订单的用户一律 `R=F=M=1`、
  `segment='未消费'`，**不参与分位计算**。否则这批占大头的零消费用户会把分位点整体压低，
  "高消费"退化成"有没有消费"。
- **每个 `ORDER BY` 都带 `user_id` 兜底**：分值并列时 `ntile` 按输入行序切桶，
  没有全序 tie-break 的话两次运行可能给出不同分桶，RFM 分段就会"抖动"。
- **R 按 `recency_days` 倒序**：新近度是"越小越好"，`DESC NULLS LAST` 把没有任何事件的人
  放在最差的一档。

分段结果是 `R分F分M分-中文名`（如 `555-重要价值客户`），"高" = 4..5 分、
"低" = 1..3 分，八种组合的映射写在作业的 `buildUserProfile` 注释里（
重要价值 / 重要保持 / 重要发展 / 重要挽留 / 一般价值 / 一般保持 / 一般发展 / 一般挽留）。

### `life_stage`：新客 → 活跃 → 沉默 → 留存

```scala
CASE
  WHEN register_dt BETWEEN DATE'$dtFrom' AND DATE'$dtTo' THEN '新客'
  WHEN active_days >= 10 THEN '活跃'
  WHEN recency_days IS NULL OR recency_days > 30 THEN '沉默'
  ELSE '留存'
END
```

顺序就是优先级。注意 `recency_days IS NULL`（窗口内零事件）判为**沉默**：
把"窗口内完全没出现"的人算成"留存"是自欺 —— 留存的定义里至少得有一次回来。

---

## `dws_user_retention`：留存矩阵（本实验的重点）

一 user 一行，只有 8 列：

```
user_id, first_active_date, active_days, d1, d3, d7, d14, d30
```

- `first_active_date` = 窗口内**首次活跃日**（`MIN(dt)`）
- `active_days` = 窗口内活跃的天数（`COUNT(DISTINCT dt)`）
- `dN` = **第 N 日当天**是否活跃的 0/1 标记：先算 `diff_days = datediff(活跃日, 首活日)`，
  再看有没有 `diff_days = N` 的那一行。所以它是"恰好第 N 天回来过"，不是"N 天之内回来过"。

### 队列第 0 天为什么取首次活跃日，而不是注册日

这是这一层最值得反复讲的一处。队列留存的定义是：

> 把 **某一天新来的一批人**切成一个队列，看这批人之后第 N 天还有多少比例的人在。

问题就出在"新来的"这三个字上。有两个候选起点：

| 起点 | 队里装的人 | 第 0 天的留存率 |
|---|---|---|
| `register_dt` 注册日 | 当天**注册**的人 | **不等于 100%** |
| `first_active_date` 首次活跃日 | 当天**首次活跃**的人 | 恒等于 100% |

用注册日当第 0 天，队里会混进一批"注册了但当天没来"的用户 —— 他们注册了，所以被算进
队列规模（分母）；但他们第 0 天没有任何行为，所以不算"第 0 天留存"（分子）。于是：

- 第 0 天留存率**永远不是 100%**，而是"注册当天就用起来了的比率"。
- 这个数本身有意义（它是一个 onboarding 转化率），但它**不是留存率**。
- 更糟的是后面每一天的比率都被同一个偏小的分母泡过一遍，整条曲线整体下移，
  而曲线看起来还是"典型的留存衰减形状"—— 错了也看不出来。

用首次活跃日当起点则是自我一致的：队列成员在定义上就是"第 0 天活跃过的人"，
所以 `day_0` 的留存数 = 队列规模，比率 = 1。**一个连自己都不满足的留存矩阵，读起来毫无意义。**

顺带，这份数据集里注册与首次活跃可以差好几天（注册完不用、隔周才回来），
所以这两个起点的差别不是理论上的小数点，是肉眼可见的。

### 截断保护：`dN = 0` 有两种含义

```scala
CAST(CASE WHEN datediff(DATE'$dtTo', first_active_date) >= 7 THEN d7 ELSE 0 END AS TINYINT) AS d7
```

只有当窗口真的延伸到头（首活日 + N ≤ `--dt-to`）才允许记 `dN = 1`；否则该队列的第 N 天
**根本还没到**，0 的含义是"未观测"而不是"流失"。作业会统计这种用户有多少并在日志里报一声：

```
[DwsBuildJob]   注意：N 个用户的 d30 观测窗口不足（首活日 + 30 天 > 2026-11-30），其 d30 记 0 但应视为未观测
```

还有一个同源的边界要记住：`first_active_date` 是**窗口内**的首次活跃，不是有史以来的首次。
窗口左端之前就活跃过的老用户，会被当成"在窗口第一天首次活跃"。所以要读"真正的首活队列"，
窗口必须覆盖数据的起点（`2025-11-26`）。

---

## `dws_restaurant_daily`：一 (restaurant, day) 一行

| 列 | 口径 |
|---|---|
| `order_cnt` / `pay_cnt` / `refund_cnt` | 全部订单 / `is_paid` / `is_refunded` |
| `gmv` | **只算已支付订单**的 `actual_amount` 之和 |
| `user_cnt` | 下单的去重用户数 |
| `avg_order_amount` | `gmv / pay_cnt`，`pay_cnt = 0` 时 NULL |
| `item_qty` | 订单行的 `SUM(quantity)` |
| `review_cnt` / `avg_rating` | 当天的评价数与平均分 |
| `restaurant_name` / `cuisine` / `city` | 取**维表快照**，不是下单发生地 |

- **主键来自订单**：订单行的 `dt` 借自父订单、评价的 `dt` 来自 `review_time`，三者同分区，
  有订单行/评价就一定有订单，所以订单键集是完整的主键集。
- **客单价的分母是"成交单数"（`pay_cnt`）而不是全部订单数**：用全部订单当分母会把取消单
  也算进去，把客单价系统性拉低。
- 店铺名 / 菜系 / 城市取维表快照，口径是"店铺自身属性"，而不是"这一单在哪儿发生的"。

---

## DWS 与 ADS 的分工：这是整门课的主轴

DWS 这一层**存在 Hive 里，不落 MySQL**，因为它服务的是另一种查询：

```mermaid
flowchart TB
    subgraph fast["快路径 · 与具体用户无关 · 毫秒级"]
        direction TB
        A1["ads.*（实验 7）<br/>提前聚合好的九张小表"] --> A2["AdsToMySQLJob"] --> A3["MySQL db_course_analytics"] --> A4["Redis 缓存"] --> A5["analytics-api 毫秒返回"]
    end
    subgraph slow["慢路径 · 与单个用户相关 · 秒级"]
        direction TB
        B1["dws.* / dwd.*（Hive）"] --> B2["Spark Thrift Server<br/>Spark SQL 现算"] --> B3["analytics-api 秒级返回"]
    end
    A5 --> FE["前端页面"]
    B3 --> FE
```

| | 快路径 | 慢路径 |
|---|---|---|
| 查什么 | 与具体用户**无关**的统计 | 与**单个用户**相关的查询 |
| 例子 | 今天多少人下单、漏斗每步流失、留存曲线 | "看一个用户的所有信息" |
| 载体 | `ads.*` → MySQL（+ Redis） | Hive 里的 `dws.*` / `dwd.*` |
| 怎么算 | Spark 批处理**提前聚合** | Spark SQL **现算** |
| 延迟 | 毫秒级 | 秒级 |

为什么 DWS 不预聚合进 MySQL：100 万个用户各自的明细**没法预先对每个用户各算一份**。
能提前算的是"整体分布"（谁都在查，且与具体用户无关），那是 [实验 7](./07-spark-ads.md) 的事；
"这个用户这一年干了什么"只能现查。两条路径的耗时差是刻意的对照，不是缺陷 ——
详见 [实验 8](./08-query-service.md)。

---

## 怎么验证

### 1. 看作业日志

四行日志的格式如下（数字随窗口而变，这里只标出列数 —— 列数是作业的契约）：

```
[DwsBuildJob]   dws.dws_user_daily <n> 行（2026-11-01 .. 2026-11-30，列 22）
[DwsBuildJob]   dws.dws_user_profile 快照 <n> 行（列 32）
[DwsBuildJob]   dws.dws_user_retention 快照 <n> 行（列 8）
[DwsBuildJob]   dws.dws_restaurant_daily <n> 行（2026-11-01 .. 2026-11-30，列 13）
```

- `dws_user_profile` 应该是 **100 万行**（= 用户维表全量），少一行都说明有人被 INNER JOIN 掉了。
- `dws_user_retention` 应等于窗口内活跃过的去重用户数。
- 有 `d30 观测窗口不足` 的提示是正常的，取决于窗口长度。

### 2. 用 SQL 自查几个不变量

```bash
# 画像：未消费应当占大头；空 segments 说明分位计算被零消费用户污染了
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT rfm_segment, count(*) AS users FROM dws.dws_user_profile GROUP BY rfm_segment ORDER BY users DESC"
```

```bash
# 留存：d1 的人数不可能超过总人数；dN 随 N 单调不增（同一个人可能第 1 天回来、第 7 天不回）
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT count(*) AS total, sum(d1) AS d1, sum(d3) AS d3, sum(d7) AS d7, sum(d14) AS d14, sum(d30) AS d30 FROM dws.dws_user_retention"
```

```bash
# 队列第 0 天：retained_users 必须恒等于 cohort_size（这就是"第 0 天 = 首活日"的直接证明）
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT count(*) AS bad_rows FROM ads.ads_retention_cohort WHERE day_n = 0 AND retained_users <> cohort_size"
```

第三条的期望结果是 `0`。如果它不为 0，说明队列起点被换成了注册日一类的东西 ——
这正是"第 0 天必须是首次活跃日"这个约束在数据上的样子。同样的断言在
[实验 7 的 `buildRetention`](./07-spark-ads.md) 里是**硬失败**（作业直接抛异常）。

### 3. 时段分布：假高峰的检查

```bash
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT active_meal, count(*) AS rows_cnt FROM dws.dws_user_daily WHERE dt = DATE'2026-11-25' GROUP BY active_meal ORDER BY rows_cnt DESC"
```

`未知` 那一档只应包含"有订单、无埋点"的用户；如果它很大，说明埋点丢了 ——
而如果不给 `未知` 而落到"夜宵"，这行就会被读成"半夜下单的用户很多"。

---

## 观察与思考

1. `cachedView` 用的是 `persist(MEMORY_AND_DISK)`。把 `dws_user_daily` 的窗口从 30 天改到
   365 天，只删掉 `.persist(...)` 这一句，作业会慢在哪里？怎么看出来（提示：Spark UI 的
   Stage 里同一个输入被扫了几次）？
2. `dws_user_daily` 的 `city` 取事件发生地，`dws_user_profile` 的 `city` 取注册地。
   如果有一个跨城出差的用户，两张表对"他在哪个城市"会给出两个答案 —— 这是 bug 吗？
3. RFM 的 `r_score` 用 `ORDER BY recency_days DESC NULLS LAST`。如果把 `NULLS LAST` 去掉，
   会有什么后果？（提示：`ntile` 遇到 NULL 会把它排在哪里？）
4. 留存矩阵的 `dN` 是"恰好第 N 天活跃"。如果业务要的是"第 N 天内任意一天活跃过"（滚动留存），
   这张表够不够用？要改哪里、改完 `ads_retention_cohort` 的口径说明要不要跟着改？

下一步：[实验 7 Spark ADS 与五类分析指标](./07-spark-ads.md) —— 把 DWD/DWS 收敛成九张
"前端一条 SQL 就能画图"的结果表，并落进 MySQL。
