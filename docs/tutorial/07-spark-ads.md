# 实验 7 · Spark ADS 应用层（人群包）

这个实验构建一个 Spark job，把 DWS 标签宽表按业务定义筛成人群包，跑出当天的 ADS 人群包并写入 Hive / HBase / MySQL 三处。重点是体会"标签宽表 → 人群包"这一跳为什么 RowKey 要反转、为什么 HBase 比 MySQL 快。

---

## ADS 层做什么

把 DWS 标签宽表按业务规则选人，输出"一个用户属于哪些人群"的明细，也就是人群包。下游广告/推荐系统直接按 `crowd_id` 拉人，不再回算标签。

做的事：

- 看懂 `CrowdComputeJob` 的 6 步：从 DWS 读标签宽表 → 用 38 种 `CrowdDef` 过滤 → 写 Hive ADS → 写 HBase 人群包 → 更新 MySQL `t_crowd_meta` / `t_crowd_user`。
- 按 I/O spec 从零写 `CrowdComputeJob.scala`：实现 38 人群定义 + 三处落库。仓库里真实的 `CrowdComputeJob.scala` 是参考答案。
- 在 DolphinScheduler 上运行 `crowd-compute` workflow，验证 HBase / Hive ADS / MySQL 三处产出一致。

这一层在整个管道的位置（完整架构见 [架构 · 数据流](../architecture/data-flow.md)）：

```
DWS 标签宽表                 Spark ADS 选人               三处落库
─────────────────            ────────────────────         ─────────────────────────────
<id>_dws.dws_user_tag  ──→   CrowdComputeJob   ──→  ┌─→ <id>_ads.ads_crowd_packet (Hive ADS)
                             (38 种 CrowdDef)   │   ├─→ default:<id>_packet       (HBase Put)
                             filterExpr 筛人    │   └─→ t_crowd_meta / t_crowd_user (MySQL)
                                                │
                                                └── 同一份 (crowd_id, user_id) 写 3 份
```

---

## 输入 Spec

唯一输入：`<id>_dws.dws_user_tag`（[实验 6](06-spark-dws.md) 的产物），按 `dt` 分区，job 当天只读 `dt='<dt>'` 的快照。

`CrowdComputeJob.readUserTags` SELECT 出来做 filter 需要的列（节选）：

| 列 | 类型 | 用途（举例） |
|----|------|-------------|
| `user_id` / `device_id` | STRING | 人群包主键 |
| `cuisine_tags` | STRING | `LIKE '%火锅%'` 命中火锅爱好者人群 |
| `taste_tags` | STRING | `LIKE '%辣%'` / `LIKE '%甜%'` |
| `active_meal` | STRING | `LIKE '%dinner%'` / `LIKE '%latenight%'` |
| `meal_scene` | STRING | `= 'family'` / `= 'business'` / `= 'date'` |
| `price_level` | INT | `>= 4` / `<= 2` / `>= 5` |
| `total_orders_30d` | INT | `>= 5` |
| `order_freq` | STRING | `= 'churn'` / `= 'low'` |
| `rfm_segment` | STRING | `= 'champions'` / `= 'loyal'` / `= 'at_risk'` / ... |
| `lifecycle_stage` | STRING | `= 'new'` / `= 'active'` / `= 'dormant'` / `= 'lost'` |
| `m_score` / `r_score` | INT | `>= 4`（复合人群） |
| `overall_conversion_rate` | DOUBLE | `>= 0.3`（高转化） / `< 0.05`（低转化） |
| `cart_to_order_rate` / `cart_count` | DOUBLE / INT | `< 0.3 AND > 3`（购物车放弃者） |
| `search_count` / `order_count` | INT | `> 5 AND = 0`（纯浏览） |
| `temporal_pattern` | STRING | `= 'weekend_oriented'` / `= 'weekday_oriented'` |
| `graph_segment` | STRING | `= 'social_influencer'` / `= 'community_hub'` |
| `city` | STRING | `IS NOT NULL AND != 'unknown'`（同城用户） |

一个坑（当前代码的真实行为）：`readUserTags` 仍然把 RFM、生命周期、漏斗转化率、图增强等列用 `CAST(0 AS ...)` / 常量填默认值（源码注释还写着“not in deployed 17-col schema”）。这是实验 6 早期“DWS 只有 17 列”假设的遗留——即使 `TagExtractionJob` 现在已经能写出 44 列，`CrowdComputeJob` 也不会读这些真实值：

- `rfm_segment` 恒为 `'low'`，`r_score` / `f_score` / `m_score` 恒为 0；
- `overall_conversion_rate` 等 rate 恒为 0.0；
- `graph_segment` 恒为 `'unknown'`。

所以 `rfm_segment = 'champions'`、`overall_conversion_rate >= 0.3`、`graph_segment = 'social_influencer'` 这类 filter 在当前链路上都命中 0（或只命中默认值）。这不是 DWS 没算，而是 ADS 读取时被硬编码覆盖了。想验证真实标签，先把 `readUserTags` 改成直接 `SELECT` DWS 的对应列。文末观察点会再展开。

---

## 输出 Spec

`CrowdComputeJob` 把同一份 `(crowd_id, user_id, ...)` 写到三个存储，分别服务不同的查询模式。

### Hive ADS：`<id>_ads.ads_crowd_packet`（按 dt 分区）

```sql
-- config/hive-ddl.sql
CREATE EXTERNAL TABLE ads_crowd_packet (
    crowd_id        STRING,    -- 例：crowd_dinner_spicy_20260625_a3f2
    user_id         STRING,
    device_id       STRING,
    crowd_name      STRING,    -- 中文名，如"晚餐辣味偏好人群"
    tags            STRING,    -- 命中的标签拼接：cuisine:..,taste:..,meal:..,scene:..
    freshness_score DOUBLE,    -- 生成当天 = 1.0，之后随时间衰减（业务定义）
    add_time        TIMESTAMP
) PARTITIONED BY (dt STRING) STORED AS ORC;
```

> **表结构差异**：`config/hive-ddl.sql` 的 ADS 是 **7 列**（含 `freshness_score`），但列顺序是 `... crowd_name, tags, freshness_score, add_time`；`init-hive-tables` 内嵌 DDL 只有 **6 列**（缺 `freshness_score`）。`CrowdComputeJob` 的 `INSERT` 顺序是 `crowd_id, user_id, device_id, crowd_name, freshness_score, tags, add_time`。Spark 对 Hive 表的 `INSERT OVERWRITE` 按**位置**匹配，所以：
> - 6 列表直接跑会报列数不匹配；
> - 7 列 config 表虽然列数够，但 `freshness_score` 和 `tags` 的位置与 job 相反，会写错列；
> - 仅 `ALTER TABLE ... ADD COLUMNS (freshness_score DOUBLE)` 会把新列追加到末尾，位置仍然不对。
>
> 要跑通，按 job `INSERT` 的 7 列顺序重建 `<id>_ads.ads_crowd_packet`（或同时调整 job 与 DDL）。

OLAP 扫描型存储——适合"这个人群包总共多少人、按 crowd_id 聚合统计"这类全表扫查询。

### HBase：`default:<id>_packet`（人群包宽表）

标准部署（`scripts/dolphinscheduler-orchestrate.py`）给 `CrowdComputeJob` 传的是 `--hbase-namespace default --hbase-table <id>_packet`，所以实际表名是 **`default:<id>_packet`**，列族 `cf`：

| RowKey | 列（cf:） | 语义 |
|--------|----------|------|
| `reversed(crowd_id) + 0x00 + reversed(user_id)` | `device_id` / `tags` / `add_time` / `expire_time` / `freshness_score` | 一行 = 一个 (人群, 用户) 隶属关系 |

> **命名/读取差异**：`CrowdComputeJob` 自己的默认参数是 `--hbase-namespace crowd --hbase-table crowd_packet`（即 `crowd:crowd_packet`），DS 部署时被覆盖成 `default:<id>_packet`。而 crowd-api 的 `CrowdQueryServiceHBaseImpl` 读的是固定配置：`application-prod.yml` 默认 `namespace=crowd` + `table=crowd_packet`，Helm 部署又把 `HBASE_NAMESPACE` 覆盖成 `default`，所以线上实际读 `default:crowd_packet`。**两种配置都不会按 `X-Student-Id` 路由到 `default:<id>_packet`**。所以“job 写入 → API 查询”要在同一张表上，需要显式改 API 配置（或后续补动态路由），否则会查不到。
>
> 另外，reader 与 writer 的 RowKey 约定并不完全一致：writer 反转 user_id，`isMember` 却用原始 user_id 拼 RowKey；`extractUserIdFromRowKey` 也只去掉前缀、没有把 user_id 反转回来。结果就是 `isMember` 基本查不到、API 返回的 user_id 是反转字符串。这是当前代码的真实 bug，实验里要能观察到。

KV 随机读型存储——适合"给我某个 crowd_id 的下 N 个 user_id"这类按前缀的分布式 scan。`expire_time` 默认是生成日期 + 90 天。

### MySQL：`t_crowd_meta` + `t_crowd_user`

- `t_crowd_meta`：38 条人群包元数据（`crowd_id` / `name` / `description` / `dimensions` / `user_count` / `gen_time` / `expire_time` / `storage_type='hbase'` / `freshness_score`），用 `INSERT ... ON DUPLICATE KEY UPDATE` 幂等写入。
- `t_crowd_user`：镜像 HBase 的人群包明细（一行 = 一个 `(crowd_id, user_id)`），用 `INSERT IGNORE` + 每人群先 `DELETE WHERE crowd_id=?` 保证幂等。这一表专门给 MySQL 后端的 `CrowdQueryServiceMysqlImpl` 做 `LIMIT/OFFSET + ORDER BY user_id` 分页——慢路径，正是下文观察点的来源。

---

## 构建要点

1. **用 `CrowdDef(name, category, description, filterExpr)` 定义人群**。每个业务人群就是一条作用于 `dws_user_tag` 列上的 Spark SQL 布尔表达式。参考实现共定义 38 种（`CrowdComputeJob` 里 `Seq(CrowdDef(...), ...)`），覆盖 8 类业务口径：菜系/口味/餐时偏好、RFM 分段、生命周期、漏斗转化、时段、图增强、地理、复合。典型例子：
   - `cuisine_tags LIKE '%火锅%'` → 火锅爱好者
   - `rfm_segment = 'champions'` → RFM 冠军
   - `rfm_segment IN ('champions','loyal') AND lifecycle_stage = 'active' AND temporal_pattern = 'weekend_oriented'` → 高价值活跃周末用户（复合）
2. **filter DWS 得每人群用户集**。`userTags.filter(crowd.filterExpr)` 一行搞定；每个 crowd 算 `count()` + SELECT 出 `(crowd_id, user_id, device_id, crowd_name, tags, freshness_score, add_time)` 七列，包装成 `CrowdResult`。
3. **写 Hive ADS：`INSERT OVERWRITE TABLE <id>_ads.ads_crowd_packet PARTITION(dt)`**。把 38 个 crowd 的 DataFrame `reduce(_.unionAll(_))` 后 `withColumn("dt", lit(dt))`，再 `createOrReplaceTempView` + `INSERT OVERWRITE ... PARTITION(dt) SELECT ...`。`SELECT` 显式列出列，但 Spark 对 Hive 表仍按**位置**匹配，所以列顺序必须和表一致（同 [实验 6](06-spark-dws.md) 的列对齐坑）。
4. **写 HBase 用 Put（BulkLoad 已弃用降级），RowKey = reversed(crowd_id) + 0x00 + reversed(user_id)**。driver `allCrowds.collect()` 后逐行 `table.put(new Put(buildRowKey(...)))`，列 `cf:device_id` / `cf:tags` / `cf:add_time` / `cf:expire_time` / `cf:freshness_score`。`writeToHBaseBulkLoad` 这个名字是历史遗留——它实际打印降级日志后调用 Put-based 的 `writeToHBase`。
5. **更新 MySQL：`t_crowd_meta` 用 `ON DUPLICATE KEY UPDATE`，`t_crowd_user` 用 `INSERT IGNORE` + 每人群先 `DELETE`**。两步都 non-fatal（MySQL 挂了不影响 Hive/HBase 主链路），但 `t_crowd_user` 必须把每人群 N 行镜像写进去——否则 MySQL 后端无数据可分页，对比就没意义。

参考实现：`db-course-spark/src/main/scala/com/db/course/spark/CrowdComputeJob.scala`。结构上 6 步：`readUserTags` 读 DWS → 内联 38 个 `CrowdDef` → `computeCrowds` 逐人群 `filter + count + select` → `writeToHive`（`INSERT OVERWRITE PARTITION(dt)`）→ `writeToHBaseBulkLoad` 降级到 `writeToHBase`（Put）→ `updateCrowdMetaInMysql` + `backfillCrowdUsersToMysql`。`buildRowKey` 是那段 reversed + 0x00 的字节拼接。

---

## 思考题

**为什么 RowKey 要双向反转？**

- 前半 `reversed(crowd_id)` 在前：同一个人群包的所有用户在 HBase 物理上连续——`scan 'default:<id>_packet', {STARTROW => reversed(crowd_id)}` 一把就能拉出整包，前缀扫描高效。
- 后半 `reversed(user_id)` 在后：同一人群包内用户均匀散布到不同 Region，避免按 user_id 字典序集中写到一个 Region 造成热点。

如果不做反转：`crowd_id` 字典序会让人群写热点；`user_id` 字典序会让同人群内新用户都堆在尾部 Region。反转是最简单的反热点手法。

**为什么用 Put 而非 BulkLoad？**

参考实现里 `writeToHBaseBulkLoad` 实际降级调用 Put——BulkLoad 需要先 sort + 生成 HFile 再 `bulkLoadHFiles()` 挂载，代码复杂度高，而且 `KeyValue`/`HFileOutputFormat2` 在 Spark 里有序列化兼容问题。教学数据量（百万级）Put 完全够用。

如果是工业级亿级数据，Put 有三个瓶颈：① WAL 同步写盘每条都要 fsync 级别开销；② RegionServer 单点写入压力（一个 Region hot 就拖慢整批）；③ driver `collect()` 把全量人群数据拉到 driver 内存，超大人群会 OOM。BulkLoad 的优势在于：写 HFile 是离线的、不经过 RegionServer、可并行、写完一步 `bulkLoadHFiles` 即可——这正是工业级场景为什么仍然要用 BulkLoad。

---

## 运行验证

环境已预部署，jar 由 CI 自动打包上传 DolphinScheduler。不部署、不打包，直接在 DS UI 跑 workflow。

### 在 DS 运行

1. 登录 DolphinScheduler：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，进入你的 project `db-course-<id>`。
2. 必须先跑完 `tag-extraction`（实验 6）——`CrowdComputeJob` 从 `<id>_dws.dws_user_tag` 读，没有 DWS 数据会直接 abort。
3. 找到 `crowd-compute` workflow（cron 每日 `03:00`），点运行；补历史日期在参数里改 `dt`。
4. 在"任务实例"页看日志，应能看到 `[CrowdComputeJob] Defined 38 crowd types` 和每个 crowd 的人数行：`[CrowdComputeJob] crowd_<category>_<dt>_<hex>: N users (...)`。

### 验证产出（三处对得上）

① HBase 人群包（在公用层 HBase 上，标准部署的表名是 `default:<id>_packet`）：

```bash
# 进 HBase shell
kubectl -n bigdata-infra-mxk exec -it deploy/hbase -- hbase shell -n

# 表是否存在
hbase:001:0> list '^default:.*_packet$'

# 按 RowKey 前缀 scan（crowd_id 反转后作 STARTROW），看头 5 行
hbase:002:0> scan 'default:<id>_packet', { LIMIT => 5 }
```

② Hive ADS 人群包（按 crowd_id 聚合，看哪些人群命中人数最多）：

```bash
kubectl -n bigdata-infra-mxk exec deploy/spark-history -- spark-sql -e \
  "SELECT crowd_id, crowd_name, COUNT(*) AS cnt
   FROM <id>_ads.ads_crowd_packet
   WHERE dt='<dt>' GROUP BY crowd_id, crowd_name
   ORDER BY cnt DESC LIMIT 10;"
```

③ MySQL 元数据 + 镜像明细：

```bash
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot "db_course_crowd_<id>" -e \
  "SELECT crowd_id, name, user_count, storage_type
   FROM t_crowd_meta ORDER BY gen_time DESC LIMIT 10;"
```

对账：同一个 `crowd_id`，HBase `count` 行数、Hive ADS `COUNT(*)`、MySQL `t_crowd_meta.user_count`、MySQL `t_crowd_user` 里该 crowd 的行数——四个数字应该一致。这是判断 job 跑通的最强信号。

---

## 几个观察点

产物：

- `<id>_ads.ads_crowd_packet`：38 种人群 × 命中用户数，按 `(crowd_id, user_id)` 一行。
- `default:<id>_packet`（HBase）：与 ADS 同样数据，RowKey 反转分布。
- `t_crowd_meta` + `t_crowd_user`（MySQL）：38 条元数据 + 镜像明细。

**同一人群包在 HBase vs MySQL 的查询性能差异**

`crowd-compute` 把同一份 `(crowd_id, user_id)` 同时写到了 HBase 和 MySQL `t_crowd_user`，这是为后续后端对比实验准备的真实数据：

- HBase 后端（`CrowdQueryServiceHBaseImpl`）：按 `reversed(crowd_id)` 前缀 scan，分布式、按 Region 并行，翻页用 `PageFilter` 或 STARTROW 推进——延迟基本恒定。
- MySQL 后端（`CrowdQueryServiceMysqlImpl`）：`SELECT ... FROM t_crowd_user WHERE crowd_id=? ORDER BY user_id LIMIT N OFFSET M`——大人群翻深页时 `OFFSET` 越大扫的行越多，延迟随页数线性增长。

同样的人群包、同样的数据，存储引擎的查询路径决定了延迟。本实验用 `X-Crowd-Backend` 切后端即可实测，并延续到 [实验 8 · 图扩展与推荐](08-graph-rec.md)。

思考题：

1. `freshness_score` 生成当天是 1.0，之后怎么衰减？参考实现里它只在写库时置 1.0，没有后台衰减任务——这是个简化。思考：真实业务里如果要每天衰减，你会把衰减放在哪一层（Spark 离线重算 vs HBase TTL vs Redis 计数）？各自的代价。
2. 38 种人群里，`high_converter`（`overall_conversion_rate >= 0.3`）在当前链路里命中人数是 0——为什么？不是 DWS 没算：`TagExtractionJob` 现在已经把 `overall_conversion_rate` 写进 DWS 了；问题在 ADS 侧 `readUserTags` 仍然 `CAST(0.0 AS DOUBLE) AS overall_conversion_rate`，把这个列硬编码成 0。所以 filter 永远是 `0 >= 0.3 → false`。思考：这种“filterExpr 引用的列被上游默认值覆盖”在真实项目里会怎么暴露（运行时不报错、只是 0 命中）？你会怎么加防护（启动时校验列名/禁止常量覆盖真实列？）。
3. 复合人群（如 `social_diffusion_seed`）依赖图增强列 `graph_segment`。当前有**两处**默认值：`TagExtractionJob.joinUserFeatures` 末尾写 `lit(null).cast("string").as("graph_segment")`（DWS 里是 NULL），`CrowdComputeJob.readUserTags` 又写 `CAST('unknown' AS STRING) AS graph_segment`。所以 `graph_segment = 'social_influencer'` 这种 filter 永远 false。这是为什么图增强人群在纯 Spark 链路里命中人数为 0——它要等图实验（Neo4j）回填 DWS，并且 ADS 侧改成读取真实列，才会有数据。

---

下一步：本实验产出的 HBase `default:<id>_packet` + Hive ADS 数据，会在 [实验 8 · 图扩展与推荐](08-graph-rec.md) 继续加工：Neo4j 共访图给 DWS 回填 `graph_segment` 让图增强人群真正命中；ALS 协同过滤从 DWS 行为数据算出个性化推荐，落到 `<id>_ads.ads_als_rec` 和 HBase `default:<id>_als_rec` 表。
