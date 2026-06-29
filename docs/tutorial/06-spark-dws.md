# 实验 6: Spark DWS 标签汇总层

> 实验 6 的核心：从零构建一个把 DWD 明细事件聚合成"一个用户一行"画像宽表的 Spark job，跑出当天的 `dws.dws_user_tag`。输入是明细事件 + 维表，输出是带 RFM / 生命周期 / 漏斗 / 时段偏好的用户标签宽表。

---

## 1. 目标 + 这一层做什么

**这一层（DWS，Data Warehouse Service）的职责**：把 DWD 的"一条事件一行"明细事实表，**按用户聚合**成"一个用户一行"的画像宽表。再往下游（ADS 人群包）就不必再扫明细，直接读这张宽表筛人。

**实验目标**

- 看懂 `TagExtractionJob` 的 12 步变换：从 DWD 读明细事件 + 维表，按 `user_id`/`device_id` groupBy，把多维偏好/RFM/生命周期/漏斗/时段特征拼成一行。
- 亲手按 I/O spec **从零写** `TagExtractionJob.scala`：你的 fork 里按本篇的输入/输出 spec 实现这个 job；仓库里真实的 `TagExtractionJob.scala` 是参考答案，跑通后再对照。
- 在 DolphinScheduler 上运行 `tag-extraction` workflow，验证 `dws_user_tag` 产出。

**这一层在整个管道的位置**（完整架构见 [架构 · 数据流](../architecture/data-flow.md)）：

```
ODS/DWD 明细                   Spark DWS 聚合              落库
─────────────────         ─────────────────────         ─────────────────────
dwd.dwd_track_event  ─┐
ods.t_restaurant      ├──→  TagExtractionJob   ──→  dws.dws_user_tag  (标签宽表)
ods.t_menu_item       │       (按 user_id 聚合)            (ORC, 分区 dt)
ods.t_order           │                                     │
                       └─────────────────────────────────────┴──→  下游 ADS 人群包
```

---

## 2. 输入 spec（schema + 示例）

`TagExtractionJob` 读三类表。注意 hive-ddl.sql 里只有 `dwd_track_event`，`t_restaurant` / `t_menu_item` 是 ODS 维表（由 `scripts/dolphinscheduler-orchestrate.py` 建表）。

### 2.1 主输入：明细事件 `dwd.dwd_track_event`（按 dt 分区）

| 字段 | 类型 | 语义 |
|------|------|------|
| `event_id` | STRING | 事件 ID（已去重） |
| `device_id` / `user_id` | STRING | 双主键，未登录时只有 device_id |
| `event_type` | STRING | `page_view` / `click` / `search` / `order` / `add_to_cart` / `pay` / ... |
| `restaurant_id` | STRING | 事件关联的餐厅（详情/下单时填充） |
| `extra_data` | STRING | JSON，`$.dish_id` 给菜级事件 |
| `event_time` | TIMESTAMP | 事件时间（Flink 已 enrich） |
| `hour` | INT | 事件小时，用于餐段分桶 |
| `city` / `district` | STRING | 地理（Flink enrich） |
| `device_type` / `os_type` | STRING | 设备维度 |
| `dt` | STRING | 分区键，job 当天只扫 `dt='<dt>'` |

示例一行：

```
event_id=ev_202606251200_a3f2, user_id=u_42, device_id=d_42, event_type=order,
restaurant_id=r_17, extra_data={"dish_id":"d_88","amount":89.0},
event_time=2026-06-25 18:42:11, hour=18, city=上海, district=浦东,
device_type=mobile, os_type=ios, dt=20260625
```

### 2.2 维表：`ods.t_restaurant`（取 cuisine / scene）

`restaurant_id` → `cuisine_type`（菜系）、`tags`（场景标签，逗号分隔，含 `family`/`business`/`date`/`solo`）。用于把每条事件 join 出"这一笔在吃什么菜系/什么场景"。

### 2.3 维表：`ods.t_menu_item`（取 taste / meal_time）

`dish_id` → `taste_tags`（口味，逗号分隔，如"辣,麻"）、`cuisine_tag`、`meal_time_tag`、`price`。通过事件 `extra_data.dish_id` 关联，用于口味偏好。

### 2.4 订单表：`ods.t_order`（30 天窗口）

`order_id` / `user_id` / `device_id` / `restaurant_id` / `actual_amount` / `status` / `create_time`。RFM、订单频次、客单价都来自它；时间窗口取 `[dt, dt+30d)`。

---

## 3. 输出 spec（schema + 语义）

输出 **一行一个用户** 的标签宽表 `dws.dws_user_tag`（ORC，分区 `dt`）。完整 DDL 见 `config/hive-ddl.sql` 的 `dws_user_tag`。关键列分组如下：

| 维度 | 列 | 示例 |
|------|----|------|
| 主键 | `user_id` / `device_id` | `u_42` / `u_42`（job 里 device_id 简化等于 user_id） |
| 基础属性 | `city` / `district` | `上海` / `浦东` |
| 偏好标签 | `cuisine_tags` / `taste_tags` / `active_meal` | `"火锅:0.8,川菜:0.6"` / `"辣:0.9,甜:0.2"` / `"dinner,lunch"` |
| 行为标签 | `price_level` / `order_freq` / `meal_scene` | `3` / `medium` / `family` |
| 设备 | `device_type` / `os_type` | `mobile` / `ios` |
| 统计指标 | `total_events_30d` / `total_orders_30d` / `total_spend_30d` / `avg_order_value` | `421` / `8` / `642.00` / `80.25` |
| **RFM** | `recency_days` / `frequency_30d` / `monetary_30d` / `r_score` / `f_score` / `m_score` / `rfm_segment` | `3` / `8` / `642.00` / `5` / `3` / `3` / `loyal` |
| 生命周期 | `lifecycle_stage` / `days_since_last_event` / `days_since_last_order` / `days_since_first_event` | `active` / `1` / `3` / `42` |
| 漏斗 | `search_count` / `detail_count` / `cart_count` / `order_count` / `pay_count` / `search_to_detail_rate` / `detail_to_cart_rate` / `cart_to_order_rate` / `order_to_pay_rate` / `overall_conversion_rate` | `12` / `8` / `5` / `3` / `3` / `0.6667` / ... |
| 时段 | `weekend_pct` / `temporal_pattern` | `65.0` / `weekend_oriented` |

**RFM 三指标的计算口径**（来自源码 `extractRFM`）：

- `recency_days` = `dt` 当天减去该用户最近一次下单日期；分桶成 `r_score`：≤7→5，≤14→4，≤21→3，≤30→2，否则 1。
- `frequency_30d` = 30 天内有效订单（`status != cancelled`）数；分桶 `f_score`：≥20→5，≥10→4，≥5→3，≥2→2，否则 1。
- `monetary_30d` = 30 天内有效订单 `actual_amount` 之和；分桶 `m_score`：≥1000→5，≥500→4，≥200→3，≥50→2，否则 1。

**`rfm_segment` 8 档**（源码 8 个 `when` 分支，**自上而下首次命中即返回**）：`champions` / `loyal` / `new_promising` / `potential_loyal` / `at_risk` / `cant_lose` / `lost` / `average`。

**`lifecycle_stage` 4 档**：`new`（首事件 ≤7 天）/ `active`（最近事件 ≤7 天）/ `dormant`（最近事件 7–30 天）/ `lost`（>30 天）。

---

## 4. 构建要点（思路 + 思考题 + 参考实现）

### 4.1 思路要点

1. **按 `user_id`/`device_id` groupBy 聚合**。未登录用户用 `COALESCE(user_id, device_id)` 作为 `user_key`，保证每个真实用户一行。所有特征抽取函数都 `groupBy($"user_key")`。
2. **菜系/口味标签从 ORDERED 事件 join 维表聚合**。菜系：事件 → join `t_restaurant` 取 `cuisine_type` → 按用户 groupBy 算每个菜系次数 → 窗口函数归一化成权重（`weight = cnt / total`，过滤 `weight < 0.01` 的噪声）→ `collect_list` 拼成 `"火锅:0.8,川菜:0.6"`。口味同理，但走 `extra_data.dish_id` → `t_menu_item.taste_tags`。
3. **RFM 三指标计算 + r/f/m 分桶 + rfm_segment 8 档**。`extractRFM` 一次性算出三个原始指标、三个分数档、一个分段。注意 `when().otherwise()` 链是**有序匹配**，第一个命中即返回——分支顺序就是语义。
4. **漏斗转化率要 full_outer join + 防除零**。`search`/`detail`/`cart`/`order`/`pay` 五个事件类型先各自 groupBy 算 count，再对五个 DataFrame 做 `full_outer` join，`na.fill(0)` 后用 `when(denom > 0, ...)` 算比率，避免 0 除。
5. **最后顺序 left_outer join 拼成宽表，INSERT 写 dws**。12 个特征 DataFrame 各自 `user_key` 上的小表，按固定顺序 left_outer join 到基础用户表上，用 `coalesce(...)` 给所有列兜底默认值（`rfm_segment` 默认 `average`、`lifecycle_stage` 默认 `new` 等），最后 `INSERT OVERWRITE TABLE dws.dws_user_tag PARTITION(dt)` 写出。

### 4.2 思考题

> 🤔 **参考实现 `TagExtractionJob.scala` 里，`loyal`（r/f/m 三项均 ≥ 3）这条分支排在 `potential_loyal`（r/f 均 ≥ 3）之前**——一个用户如果 r/f/m 都 ≥ 3 会先被 `loyal` 命中返回，那什么样的用户才会走到 `potential_loyal`？答案是**几乎没有**（要同时满足 r/f ≥ 3 但 m < 3，且不被前面 `champions`/`loyal` 拦下）。也就是说，参考实现里 `potential_loyal` 这个分支**几乎不可达**，是一处真实的逻辑冗余。
>
> 你怎么看？做实验时你可以：① 按源码原样实现（接受冗余，跑出来 `potential_loyal` 人数几乎为 0）；或者 ② 思考一下 `loyal` 应该放在哪、`potential_loyal` 的真实意图是什么（按业务理解它应该接住"近期活跃但 m 还没起来"的人），自己写一版更合理的顺序，并在笔记里记录你改了什么、为什么。两条路都能拿满分，重点是**看懂分支顺序的语义**——这正是本实验想让你体会的"标签口径定义 ≠ 代码里 if-else 顺序"。

### 4.3 参考实现

**参考实现：`db-course-spark/src/main/scala/com/db/course/spark/TagExtractionJob.scala`**。它把上述 12 步拆成 12 个 `extractXxx` 私有方法（`extractCuisinePreferences` / `extractTastePreferences` / `extractActiveMealTime` / `extractPriceLevel` / `extractOrderFrequency` / `extractMealScene` / `extractDeviceInfo` / `extractRFM` / `extractLifecycle` / `extractFunnelConversion` / `extractTemporalPatterns` / `computeUserStats`），最后 `joinUserFeatures` 顺序 join 成宽表，`writeUserTags` 用 `INSERT OVERWRITE TABLE ... PARTITION(dt)` 写出。

> ⚠️ **真实部署的 Hive 表只有 17 列**：仓库里 `TagExtractionJob` 算出 42 列特征，但 DS 部署的 `dws_user_tag` 实际只有 17 个非分区列（见 `scripts/dolphinscheduler-orchestrate.py` 的 init DDL）。`writeUserTags` 因此**显式按表列名投影**（`SELECT user_id, device_id, cuisine_tags, ... tag_gen_date, dt`），不是 `insertInto` 位置匹配——否则会抛 `INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS`。你写的时候也要用列名投影，别用 `df.write.insertInto(...)`。

---

## 5. 运行验证

> 你的环境已预部署，jar 由 CI 自动打包上传 DolphinScheduler。**不部署、不打包**——直接在 DS UI 跑 workflow。

### 5.1 在 DS 运行

1. 登录 DolphinScheduler：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，进入你的 project `db-course-<id>`。
2. 找到 `tag-extraction` workflow（cron 每日 `02:30`），点 **运行**；想补历史日期就在参数里改 `dt`。
3. 在"任务实例"页看日志，应能看到 `[TagExtractionJob] dwd_track_event dt=<dt> has N records.` 以及末尾 `[TagExtractionJob] Verified: M rows in dws_user_tag for dt=<dt>`。

### 5.2 查表验证

```bash
# spark-sql 查 DWS 宽表（库名是 <id>_dws，DS 按学号拼的）
kubectl -n bigdata-infra-mxk exec deploy/spark-history -- spark-sql -e \
  "SELECT user_id, cuisine_tags, taste_tags, active_meal,
          rfm_segment, lifecycle_stage, overall_conversion_rate
   FROM <id>_dws.dws_user_tag
   WHERE dt='<dt>' LIMIT 5;"
```

再按 `rfm_segment` 分组 count，验证你实现的分段口径：

```bash
kubectl -n bigdata-infra-mxk exec deploy/spark-history -- spark-sql -e \
  "SELECT rfm_segment, COUNT(*) AS cnt
   FROM <id>_dws.dws_user_tag
   WHERE dt='<dt>' GROUP BY rfm_segment ORDER BY cnt DESC;"
```

如果 `potential_loyal` 行数几乎是 0，说明你（和参考实现一样）落在了 §4.2 那个分支冗余里——这是观察点，不是 bug。

---

## 6. 观察与思考

**这一层的产物**

- `dws.dws_user_tag`：每个 `user_id` 一行，宽表覆盖菜系/口味/餐时偏好、RFM、生命周期、漏斗转化率、时段偏好。后续 ADS 人群包完全基于它筛人，**不再回扫明细**。
- 每天一份快照，按 `dt` 分区覆盖（`INSERT OVERWRITE PARTITION(dt)`）。

**思考题**

1. **为什么要做成"一个用户一行"的宽表？** 想想 ADS 层筛 38 种人群时，如果每次都从明细事件算 RFM 会发生什么（全表扫 + 聚合 × 38）。DWS 把聚合结果物化下来，是空间换时间的经典做法。
2. **菜系/口味标签为什么用归一化权重而不是计数？** 不同用户活跃度差异巨大，原始计数不可比；归一化成 `0~1` 权重后才能跨用户比较偏好强度。
3. **device_id 在 job 里直接等于 user_id，这样合理吗？** 参考实现里 `device_id = user_id` 是简化。真实场景里未登录用户用 device_id 作主键、登录后能 user_id 关联——思考一下如果要做这种"跨设备身份合并"，你要改哪几处 groupBy 的 key。

---

## 下一步

`dws.dws_user_tag` 是 ADS 层的输入。**实验 7（Spark ADS 人群包）** 会读这张宽表，用 38 个 `CrowdDef(filterExpr)` 把符合业务定义的用户选出来，写到 Hive ADS / HBase / MySQL 三处，并对比 HBase 与 MySQL 后端的查询性能差异。
