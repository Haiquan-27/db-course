# 实验 7 · Spark ADS 与五类分析指标

ADS（Application Data Service）是数仓的最后一层：它不再回答"数据长什么样"，
而是回答"前端要的那张图，一条 SQL 能不能直接画出来"。这一层的每一行都是**与具体用户无关**的
统计量 —— 事件量、漏斗各步人数、分布区间占比、榜单名次、留存曲线。因为与具体用户无关，
它们可以**提前算好**；提前算好了，前端查起来就是毫秒。

本实验读两个文件：

- `db-course-spark/src/main/scala/com/db/course/spark/AdsBuildJob.scala` —— 算九张 `ads.*` 表
- `db-course-spark/src/main/scala/com/db/course/spark/AdsToMySQLJob.scala` —— 把它们搬进 MySQL

以及一份契约：`deploy/helm/db-course/files/schema/analytics.sql`（MySQL 侧的 DDL，
由 Helm hook `db-course-mysql-init` 在每次 `helm upgrade` 时幂等执行）。

```mermaid
flowchart LR
    DWD["dwd.*<br/>dwd_event / dwd_order / dwd_order_item<br/>dwd_funnel_step / dwd_ad_event / 维表"]
    DWS["dws.*<br/>dws_user_daily / dws_user_retention"]
    ADS["AdsBuildJob"]
    HIVE["ads.*（Hive / ORC）<br/>九张表"]
    M2M["AdsToMySQLJob"]
    MY["MySQL db_course_analytics"]
    API["analytics-api<br/>+ Redis 缓存"]
    DWD --> ADS
    DWS --> ADS
    ADS --> HIVE
    HIVE --> M2M
    M2M --> MY
    MY --> API
```

---

## 你要做什么

1. 认下九张表与[前端七个页面](../architecture/data-flow.md)的对应关系（表在下面）。
2. 逐类读懂**指标口径**：事件分析、漏斗、分布、排行榜、留存队列、点击热力、总览。
3. 读懂 `AdsToMySQLJob` 为什么**不是**一句 `df.write.mode("overwrite")`。
4. 用几条 SQL 把"自洽性约束"跑一遍 —— 这是你以后接手任何数仓都能用的自查手段。

```bash
# 1) 在 Hive 里算九张表（可只算几张）
bash scripts/jobs/run-stage.sh ads-build --dt-from today-30 --dt-to today-1

# 2) 搬进 MySQL（先看会写什么）
bash scripts/jobs/run-stage.sh ads-to-mysql --dt-from today-30 --dt-to today-1 --dry-run
bash scripts/jobs/run-stage.sh ads-to-mysql --dt-from today-30 --dt-to today-1
```

参数（来自 `AdsBuildJob.main`）：

| 参数 | 默认 | 作用 |
|---|---|---|
| `--dt-to` / `--dt-from` | 必填 / `= --dt-to` | 窗口（UTC） |
| `--dt` | — | 单日的别名：给了它就从 = 到 = 同一天 |
| `--tables` | 全部 | `overview,event,funnel,distribution,leaderboard,retention,click_grid,meta` |
| `--funnel-windows` | `1,7,30` | 漏斗与分布的统计窗口天数列表 |
| `--periods` | `day,week,month` | 排行榜的周期 |
| `--top-n` | `100` | 每个榜单保留前几名 |
| `--grid-size` | `20` | 热力网格每边的格数 |
| `--min-cohort-size` | `100` | 小于它的队列只**提示**不过滤 |

> `ads-build` 的 `--tables` 用的是**逻辑名**（`overview`），`ads-to-mysql` 的 `--tables`
> 用的是**表名**（`ads_overview_daily`）—— 前者决定"算哪几张"，后者决定"搬哪几张"。

---

## 九张表 ↔ 五类分析（+ 两个元数据 + 总览）

| # | 表 | 分析类型 | 前端页面 |
|---:|---|---|---|
| 1 | `ads_overview_daily` | 总览（平台级日指标） | `/overview` |
| 2 | `ads_event_daily` | 事件分析 | `/events` |
| 3 | `ads_funnel_daily` | 漏斗分析 | `/funnel` |
| 4 | `ads_distribution` | 分布分析 | `/distribution` |
| 5 | `ads_leaderboard` | 排行榜 | `/leaderboard` |
| 6 | `ads_retention_cohort` | 留存队列 | `/retention` |
| 7 | `ads_click_grid` | 点击热力 | `/heatmap` |
| 8 | `ads_dimension_meta` | 元数据：分布可选维度 | `/distribution` 下拉 |
| 9 | `ads_board_meta` | 元数据：榜单清单 | `/leaderboard` 下拉 |

八张是数据表（1..7 带 `dt` 分区，6、8、9 是无分区快照），两张元数据表是给前端下拉用的：
前端**不该硬编码维度清单**，否则加一个维度要同时改 Spark、DDL、前端三处，必然漂移。

---

## 口径先说死：`login` 是 DWD 派生的事件

!!! warning "「登录」的口径"
    数据集**没有原生 `login` 事件**，平台在 DWD 层派生了一条（见 [实验 5](./05-spark-dwd.md)）：

    - **注册** = `users.register_time` 落在窗口内
    - **登录 = 派生的 `login` 事件**（每个"当天有会话"的 `(user_id, dt)` 一条，
      判据是 `session_id` 去重）—— 与"活跃用户"口径逐字相同
    - 浏览 = 有 `page_view`
    - 下单 = 派生的 `order` 事件（由 `orders.create_time`）
    - 支付 = `orders.pay_time` 非空

这条口径贯穿 `ads_overview_daily.dau`、`ads_funnel_daily` 的第 2 步、
`ads_event_daily` 里 `event_name='login'` 的那一行，它们必须**同源**。所以"登录事件在哪"
这个问题的答案是：**在 `dwd_event` 里，由 DWD 派生** —— ODS 里没有，也不该硬造。
把 `dau` 写成"当天有任何事件的用户"是错的（那是 UV，不是 DAU），
而且在本文数据集里两个数差得不多 —— **错了也很难被发现**，只能靠口径钉死。

`dau` 在 `AdsBuildJob.buildOverview` 里的实现（仍是"当天有会话"，与派生 `login` 的 uv
逐日等价 —— 验证时拿两条 SQL 一比就是本次改造最强的一致性断言）：

```sql
COUNT(DISTINCT CASE WHEN session_id IS NOT NULL AND session_id <> '' THEN user_id END) AS dau
```

MySQL 侧 DDL 里的列注释也写着同一句话，代码和文档对得上：

```sql
dau BIGINT NOT NULL DEFAULT 0 COMMENT '当日活跃用户数 = 当日有会话的去重用户 —— 这就是"今天登录的用户"口径，与 dwd_event 里 event_name=login 的 uv 等价'
```

---

## 1 总览 `ads_overview_daily`

一天一行。作业先造一个日期骨架 `__days`（`explode(sequence(dtFrom, dtTo, INTERVAL 1 DAY))`），
再 LEFT JOIN 三块聚合 —— 保证**区间内每一天都有行**，哪怕那天没有任何事件。
否则前端折线会断，而"断掉的折线"和"那天真是 0"看起来一样。

| 列 | 口径 |
|---|---|
| `pv` | `event_name = 'page_view'` 的条数 |
| `sessions` | 去重 `session_id`（非空） |
| `dau` | 去重"有会话的 `user_id`"（= 登录口径） |
| `new_users` | `dwd_user.register_dt` 落在该日的人数 |
| `order_users` / `order_cnt` | 当天下单的去重用户数 / 订单数 |
| `pay_users` / `pay_cnt` | `is_paid` 的去重用户数 / 订单数 |
| `gmv` | **只算已支付订单**的 `actual_amount` 之和 |
| `arpu` | `gmv / dau`，`dau = 0` 时给 0 |
| `aov` | `gmv / pay_cnt`（客单价），分母是**成交单数** |
| `refund_cnt` | `event_name = 'refund'` 的条数 |

两个比率都 `CAST(... AS DECIMAL(12,2))` —— 不是 18,2：MySQL 里这两列就是 `DECIMAL(12,2)`，
按列宽落库才不截断、不溢出（这一点在 `analytics.sql` 与作业里是成对写死的）。

---

## 2 事件分析 `ads_event_daily`

一天 × 一个 `event_name` 一行 —— 一天最多 **12** 行（10 个原生事件 + 派生的 `login` / `order`）。

| 列 | 口径 |
|---|---|
| `pv` | 事件发生次数（`COUNT(*)`） |
| `uv` | 去重 `user_id` |
| `device_uv` | 去重 `device_id` |
| `sessions` | 去重 `session_id` |
| `events_per_user` | `pv / uv`（触发强度），`uv = 0` 时给 0 |

`uv` / `device_uv` 用 `COUNT(DISTINCT ...)`，它**自动排除 NULL** —— 补不回身份的匿名事件
`user_id` 仍为空（DWD 已经用 `dwd_id_map` 补过一轮），所以"事件分析的 uv"只含能归到人的部分；
`event_name='login'` 那一行的 `uv` 与总览的 `dau` 逐日相等。

!!! warning "UV 不能跨事件相加"
    同一个人可能既 `page_view` 又 `pay`。把各事件的 `uv` 加起来会大于真实用户数 ——
    这个数没有意义。要"总 UV"就用总览的 `dau`，不要在事件分析里做加法。

---

## 3 漏斗 `ads_funnel_daily`：五步与逐级取交集

口径：**注册 → 登录 → 浏览 → 下单 → 支付**（`STEP_NAMES`）。

| step_no | step_name | 数据来源 |
|---:|---|---|
| 1 | 注册 | `dwd_user.register_dt` 落在窗口内 |
| 2 | 登录 | `dwd_funnel_step` 中 `step_no = 2`（= 派生的 `login` 事件） |
| 3 | 浏览 | `dwd_funnel_step` 中 `step_no = 3`（`page_view`） |
| 4 | 下单 | `dwd_funnel_step` 中 `step_no = 4` |
| 5 | 支付 | `dwd_funnel_step` 中 `step_no = 5` |

第 1 步不读 `dwd_funnel_step` 而读 `dwd_user`：两者在"窗口内注册用户集合"上等价，
但 `dwd_user` 是一人一行的 100 万行快照，比带着 2..5 步全部行的事实表便宜。

### 窗口漏斗

`--funnel-windows`（默认 `1,7,30`）同时服务于漏斗与分布。每个 `(dt, window_days)` 的窗口是
`[dt - (window_days - 1), dt]`，左端不会早于 `--dt-from`：

```sql
SELECT d.dt AS dt, w AS window_days,
       greatest(DATE'...', date_sub(d.dt, w - 1)) AS start_dt
FROM (SELECT explode(sequence(...)) AS dt) d
LATERAL VIEW explode(array(1,7,30)) x AS w
```

### 逐级取交集，不是各步各自去重

这是漏斗唯一容易做错的地方。每个用户先被压成 `(dt, window_days, user_id)` 一行，
带五个 0/1 标志 `s1..s5`；然后

```sql
SUM(s1)                        AS c1,   -- 第 1 步人数
SUM(s1 * s2)                   AS c2,   -- 第 1 步 ∩ 第 2 步
SUM(s1 * s2 * s3)              AS c3,
SUM(s1 * s2 * s3 * s4)         AS c4,
SUM(s1 * s2 * s3 * s4 * s5)    AS c5
```

`S_k = S_{k-1} ∩ T_k`。各步**独立**去重会得到"当天支付的人不一定当天浏览过"的非单调序列 ——
画出来是个狐狸头形状的怪漏斗，而且 `users` 不递减。**那是 bug 不是数据特征**，
所以下一节把"单调不增"直接当成断言来用。

### 两个比率

| 列 | 分母 | 用途 |
|---|---|---|
| `step_rate` | 上一步的人数（第 1 步用自身兜底 → 1.0） | 看"这一步流失了多少" |
| `overall_rate` | 第 1 步的人数 | 前端画漏斗 |

窗口内一个用户都没有时，`__combos` 左连接会把 `(dt, window)` 补成全 0 —— 漏斗不会缺步。

---

## 4 分布 `ads_distribution`：主体 × 维度 × 区间

一 (dt, window_days, subject, dimension, bucket) 一行。八个维度：

| dimension | dimension_cn | 区间（`bucket`） |
|---|---|---|
| `active_days` | 活跃天数 | `1天 / 2-3天 / 4-7天 / 8-14天 / 15-30天 / 30天以上` |
| `event_cnt` | 事件次数 | `1-10 / 11-50 / 51-200 / 201-1000 / 1000以上` |
| `amount` | 消费金额 | `0元(未消费) / 1-50元 / 50-200元 / 200-500元 / 500-1000元 / 1000元以上` |
| `active_hour` | 活跃时段 | `00时 … 23时`（UTC 小时，不转本地时区） |
| `device_type` | 设备类型 | 取值本身 |
| `city` | 城市 | 取值本身 |
| `register_channel` | 注册渠道 | 取值本身 |
| `age_band` | 年龄区间 | 取值本身 |

四条设计约束，每一条都是为了"占比之和 ≈ 1"这个可检查的性质：

1. **分母统一为"窗口内活跃过的用户"**（`dws_user_daily` 里有行的人，去重后计数）。
   各维度共用同一个分母，于是同一个 `(dt, window, subject)` 下不同维度的 `ratio` 可以横向比较。
   分类维度的取值来自 `dwd_user` 快照，但**人群仍限定在窗口活跃用户**，
   否则分母会变成全量 100 万、窗口就没意义了。
2. **每人每个维度恰好落一个桶。** `active_hour` 特别处理：一个用户在一个窗口里可能跨多个小时
   活跃，直接分桶会让他进多个桶、占比之和 > 1。所以取**活跃天数最多的那个小时**，
   并列取小时小者（可重放）。
3. **消费金额左连接补 0。** 窗口内没有支付订单的人落进 `0元(未消费)` 桶，而不是从分布里消失
   （消失会让各桶之和小于总人数，前端百分比加起来不到 100%）。
4. **空桶也输出一行。** 固定分桶维度先把桶清单 CROSS JOIN 到出现过的 `(dt, window)` 上，
   再左连接计数 —— 计数 0 也输出，前端柱状图的坐标轴才稳定。
   分类维度的 `bucket_order` 是"按人数降序的稠密序号"：前端直接按它排，
   不要去给城市名做字符串排序（那是错的）。

> `event_cnt` 用的是 `dws_user_daily` 里那 **12** 个事件计数列之和（数据集原生的 10 个 +
> 派生的 `login` / `order`，见 [实验 6](./06-spark-dws.md)）。凑齐全集是这个桶能与事件分析
> 对上的前提 —— 少算一列，桶就系统性偏低，而标签写的是"窗口内事件总数"。

---

## 5 排行榜 `ads_leaderboard`：TopN + 名次 + 名次变化

五个榜单 × 三个周期（`day` / `week` / `month`）：

| board | board_cn | 指标 | 单位 | 口径 |
|---|---|---|---|---|
| `user_amount` | 大R消费榜 | `SUM(actual_amount)` | 元 | 只算 `is_paid` |
| `user_order_cnt` | 下单次数榜 | `COUNT(*)` | 单 | 全部订单 |
| `restaurant_gmv` | 餐厅 GMV 榜 | `SUM(actual_amount)` | 元 | 只算 `is_paid` |
| `city_gmv` | 城市 GMV 榜 | `SUM(actual_amount)` | 元 | 只算 `is_paid` |
| `item_sales` | 菜品销量榜 | `SUM(quantity)` | 份 | 下单份数，**含未支付/已取消的订单行** |

- **`week` 的 `dt` 是该周周一**：Spark 的 `date_trunc('week', d)` 以**周一**为首日。
  `month` 取 1 号。
- **名次**：按 `metric_value` 降序，并列时用 `dim_key` 升序兜底（保证同一份输入两次跑名次一致，
  否则 `prev_rank` / `rank_delta` 会随机抖动，看起来像榜单在乱跳）。取 `rank <= top-n`。
- **上一期名次**：把当前期整体**平移**一个周期长度去自连接（day 平 1 天、week 平 7 天、
  month 平 1 个月），而不是去读上一次跑的输出。平移后的起点若不在本次区间里（第一个周期），
  连接不上 ⇒ `prev_rank` 为 NULL。

| 列 | 含义 |
|---|---|
| `rank` | 本期名次，从 1 开始 |
| `prev_rank` | 上一期名次，**NULL = 新上榜** |
| `rank_delta` | `prev_rank - rank`，**正数 = 名次上升**，0 = 持平 |

!!! warning "`rank_delta` 的空值不是"下降""
    前端会把它显示成 `new`。如果一个 `dim_key` 上一期排在 TopN 之外（比如第 150 名），
    它这一期进榜时 `prev_rank` 也是 NULL —— 所以"新上榜"的准确含义是
    **"上一期不在榜内"**，而不是"上一期不存在"。

**三种 period 必须一次写出。** `day` / `week` / `month` 共用同一个 `PARTITION (dt)`：
分三次 `INSERT OVERWRITE` 的话，后一次会把前一次写进同 `dt` 的分区清掉
（week 的 `dt` 是周一，也可能就是 day 的某一天）。所以作业把三种 period 合成一个
DataFrame 一次写，配合 `SparkSupport` 设的 `partitionOverwriteMode=dynamic`
（只覆盖本次写到的分区）正好成立。

---

## 6 留存队列 `ads_retention_cohort`

无分区快照。来源是 [实验 6](./06-spark-dws.md) 的 `dws_user_retention`：

| 列 | 口径 |
|---|---|
| `cohort_date` | 队列日期 = 用户**首次活跃日** `first_active_date` |
| `day_n` | 第几日：`0, 1, 3, 7, 14, 30` |
| `cohort_size` | 该日首活的用户数 |
| `retained_users` | 第 N 日仍活跃的用户数，**恒 ≤ `cohort_size`** |
| `retention_rate` | `retained_users / cohort_size` |

- **`day_n = 0` 用队列规模兜底**（`CASE x.day_n WHEN 0 THEN co.cohort_size ...`），
  所以第 0 天的留存数恒等于队列规模、比率恒为 1 —— 这就是"队列起点必须是首次活跃日"的
  直接结果（原因见 [实验 6](./06-spark-dws.md)）。
- **硬断言**：作业写完立刻检查

  ```scala
  val bad = spark.sql("SELECT COUNT(*) FROM ads.ads_retention_cohort WHERE retained_users > cohort_size")
  if (bad > 0) throw new IllegalStateException("...队列口径错了（retained 必须是 cohort 的子集）")
  ```

  超了说明 `day_n` 的口径把队列外的人也算了进来（比如按活跃日而非首活日分队列），
  会画出一条 > 100% 的留存曲线。**宁可作业红。**
- **小队列不过滤只提示**：`--min-cohort-size`（默认 100）以下的队列照样输出并记一条 note ——
  几十个人的队列留存率波动极大，前端别当趋势看。

---

## 7 点击热力 `ads_click_grid`

数据源是数据集的 `ad_clicks`（`click_x` / `click_y` / `viewport_width` / `viewport_height`）。

原始点击坐标是 **CSS 像素**，视口宽高各不相同 —— 手机上的 `x=375` 和桌面上的 `x=375`
完全不是同一个位置，直接按像素分桶会得到一个没有意义的偏态热力图。所以先归一化、再分桶：

```sql
least(grid_size - 1, CAST(CAST(click_x AS DOUBLE) / viewport_width  * grid_size AS INT)) AS grid_x,
least(grid_size - 1, CAST(CAST(click_y AS DOUBLE) / viewport_height * grid_size AS INT)) AS grid_y
```

- 维度列是 `placement`（`home_banner/home_recommend/search_top/order_success`）——
  `ad_clicks` 里根本没有"页面"这个概念。
- 过滤条件：`is_click`、`click_x/y` 非空、`viewport_width > 0 AND viewport_height > 0`
  （除零）。留着不合规的行只会让 `grid_y` 是 NULL，落库毫无用处。
- `clicks` 是行数，`users` 是去重 `user_id` —— 匿名会话为空，所以 `users` 可能小于 `clicks`。

---

## 8/9 元数据 `ads_dimension_meta` / `ads_board_meta`

```sql
-- 分布分析的维度清单（8 行）
subject, dimension, dimension_cn, bucket_unit, remark
-- 榜单清单（5 行）
board, board_cn, metric_unit, sort_desc
```

**行集合必须与真正实现的维度 / 榜单逐条对应**：前端拿它渲染下拉，多一行就是点进去空图，
少一行就是新维度藏起来了。加维度时两处一起改。

---

## `AdsToMySQLJob`：为什么不是一句 `df.write.mode("overwrite")`

这是本实验第二个重点。同步作业的形状是"通用搬运工"，而不是每张表写一段：

### 列清单从 MySQL 读，不写在 Scala 里

权威的列定义只有一处 —— `files/schema/analytics.sql`。作业从
`information_schema.columns` 按 `ORDINAL_POSITION` 读列名（并排除 `updated_at`，
它是 MySQL 自己维护的），再按这个顺序 `select`：

```sql
SELECT COLUMN_NAME FROM information_schema.columns
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
ORDER BY ORDINAL_POSITION
```

好处是加一列只改 DDL 和新列的计算；代价是列名写错在 Scala 侧不再编译期报错，
所以每次同步都做一次**列核对**：Hive 表的列集合必须与 MySQL 表完全相同，
且**非 `dt` 列**的相对顺序一致，否则直接失败。

> 为什么只比"非 `dt` 列"：Spark 把分区列放在最后（`spark.table(t).columns` = 数据列 ++ 分区列），
> 而 MySQL 的 DDL 里 `dt` 是主键首列、必须排第一。两边都对，直接比整体顺序会把
> 六张带 `dt` 的表全部误判成不一致。

### 幂等：按范围删、再追加

| 表类型 | 做法 |
|---|---|
| 带 `dt` 的（overview/event/funnel/distribution/leaderboard/click_grid） | `DELETE FROM t WHERE dt BETWEEN ? AND ?` 之后 append |
| 不带 `dt` 的（retention/dimension_meta/board_meta/维表） | `TRUNCATE` 之后 append |

用**范围删**而不是 `TRUNCATE`：补跑某一天时不该把其它天抹掉。

### 为什么不用 `df.write.mode("overwrite")`

JDBC 的 `overwrite` 是 **DROP TABLE + CREATE TABLE**，会把 `analytics.sql` 里手写的
索引、`COMMENT`、精确列宽换成 Spark 按 DataFrame 推出来的版本：索引全丢、列宽按默认值给。

后果是**静默的性能塌方** —— 表还在、数据也对，只是前端从毫秒变秒级，
而且没人会想到是同步作业顺手把索引删了。所以表结构由 DDL 管，作业只管往里放数。

### 失败隔离与退出码

每张表单独 `try`：一张表挂了不影响其它表，最后若还有失败的表，
作业把失败清单打出来并以**非 0 退出码**结束（`sys.exit(1)`）—— 让 `run-all.sh` 的
"失败即停"能生效。`--dry-run` 只打印"会写多少行、多少列"，一行不写。

### Redis 缓存的位置：不在这一层

缓存不在 Spark 侧，在 **API 侧**（`AnalyticsCacheService`）：

- key 由调用方**显式拼全**所有影响结果的参数（漏一个参数不是慢，是**错**：
  切了维度但图没变，且只在缓存命中时复现）。
- TTL 默认 300 秒（`ADS_CACHE_TTL`）—— 数据是 T+1 的，缓存比批处理还新没有意义；
  设长了只会让补数之后的页面继续显示旧数字。
- Redis 挂了当没有它，照样回 MySQL 取 —— 缓存是加速器不是数据源。

---

## 自洽性约束：学生自查的手段

这几条是"指标对不对"的可执行判据。放在一起看，它们构成一张网：
任何一条被破坏，都指向一个具体的口径错误。

| # | 约束 | 被破坏意味着 |
|---:|---|---|
| 1 | 漏斗 `users` 沿 `step_no` **单调不增** | 各步独立去重了（没做逐级交集） |
| 2 | 同一 `(dt, window, subject, dimension)` 下各桶 `ratio` 之和 **≈ 1** | 有人落了多个桶或没落桶（如 `active_hour` 没取主导小时） |
| 3 | `rank_delta = prev_rank - rank`；**空值 = 新上榜**，0 = 持平 | 名次列被前端当说明了，或排序不稳定 |
| 4 | `retained_users <= cohort_size`（且 `day_n = 0` 时相等） | 队列起点不是首次活跃日（见 [实验 6](./06-spark-dws.md)） |
| 5 | `ads_overview_daily` 在窗口内**每天恰好一行** | 日期骨架没生效（那天没数据就缺行） |

自查 SQL（只读控制台的用法见 [实验 8](./08-query-service.md)）：

```bash
# 1) 漏斗单调性：任何一行返回都说明漏斗坏了
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT dt, window_days, step_no, users, prev_users FROM (SELECT dt, window_days, step_no, users, lag(users) OVER (PARTITION BY dt, window_days ORDER BY step_no) AS prev_users FROM ads.ads_funnel_daily) t WHERE prev_users IS NOT NULL AND users > prev_users"
```

```bash
# 2) 分布占比之和：每个分组应当 ≈ 1（这里只看偏离 1 超过 1e-6 的）
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT dt, window_days, subject, dimension, sum(ratio) AS ratio_sum FROM ads.ads_distribution GROUP BY dt, window_days, subject, dimension HAVING abs(sum(ratio) - 1) > 1e-6"
```

```bash
# 4) 留存：retained 不能超过 cohort
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT count(*) AS bad_rows FROM ads.ads_retention_cohort WHERE retained_users > cohort_size"
```

前两条的期望结果都是**空**，第四条是 `0`。

---

## 怎么验证跑通了

### 1. 作业日志

```
[AdsBuildJob]   ads.ads_overview_daily <n> 行（列 13）
[AdsBuildJob]   ads.ads_funnel_daily <n> 行（列 7）
[AdsBuildJob]   注意：<k> 个队列规模 < 100，留存率噪声大（仍保留输出）
[AdsToMySQLJob] ads_overview_daily：窗口 2026-11-01..2026-11-30 <n> 行，13 列
```

`ads-overview` 的列数应当是 **13**（12 个指标 + `dt`），`ads-funnel-daily` 是 **7**
（6 个指标 + `dt`）—— 与 `analytics.sql` 逐列对齐，对不上作业会直接报错而不是写错位。

### 2. 五个页面各打一个接口

```bash
# 总览：一天一行
curl -s 'http://test2.bbt.sspu.edu.cn/api/analytics/overview?from=2026-11-01&to=2026-11-30'

# 事件分析（可按事件名过滤）
curl -s 'http://test2.bbt.sspu.edu.cn/api/analytics/events/daily?from=2026-11-01&to=2026-11-30&eventName=page_view'

# 漏斗（window = 归因窗口天数）
curl -s 'http://test2.bbt.sspu.edu.cn/api/analytics/funnel?from=2026-11-01&to=2026-11-30&window=7'

# 分布（dimension 必填，可选值来自 /distribution/dimensions）
curl -s 'http://test2.bbt.sspu.edu.cn/api/analytics/distribution?from=2026-11-01&to=2026-11-30&window=7&subject=user&dimension=active_days'

# 排行榜（board / period / topN）
curl -s 'http://test2.bbt.sspu.edu.cn/api/analytics/leaderboard?board=user_amount&period=week&topN=20'
```

响应里 `source` / `elapsedMs` 这类字段是**刻意**留的：同样的数据，
这些接口是毫秒，而 [实验 8](./08-query-service.md) 的单用户点查是秒级。

### 3. 补一天不会动别的天

```bash
bash scripts/jobs/run-stage.sh ads-to-mysql --dt-from 2026-11-01 --dt-to 2026-11-01 --dry-run
```

`--dry-run` 会打印"窗口 2026-11-01..2026-11-01、多少行、多少列"—— 范围删就是这么小的一个范围。
去掉 `--dry-run` 真跑一次，再去打 `/overview?from=2026-11-25&to=2026-11-25`，行数不变。

---

## 观察与思考

1. `dau` 与 `ads_event_daily` 里所有事件的 `uv` 之和：哪个大？为什么？
   （提示：`uv` 是去重用户数，而 `dau` 是"有会话"的用户数）
2. 漏斗窗口从 1 天改成 7 天，第 5 步的人数会怎么变？窗口 30 天时为什么 `users` 可能不再
   单调不增？（提示：回想 `S_k = S_{k-1} ∩ T_k` 里的 `T_k` 是在哪个窗口上取的）
3. `item_sales` 榜的销量含未支付订单的份数。如果业务要"净销量"（只算已支付），
   要改哪一处？为什么作业注释里说"要净销量得再 join `dwd_order`"？
4. `AdsToMySQLJob` 的列核对为什么比的是"列名集合相同 + 非 dt 列顺序一致"，
   而不是"列完全相等 + 顺序完全一致"？

下一步：[实验 8 点查与查询服务](./08-query-service.md) —— 把慢路径（Spark Thrift Server
对 Hive 现算）和快路径摆在一起，看两条路径的耗时差从哪来。
