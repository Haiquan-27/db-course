# VM 3-Host Master 适配计划（本地执行）

> 状态：`feat/chunked-backfill` 执行中；365 天全量因 EX_DISK/qcow2 空间限制不可行，计划收缩为 **1-2 个月窗口**（见 0/5）。
> 当前分支：`feat/chunked-backfill`（本地未推送）
> 数据窗口：数据集全量 365 天（`2025-11-26` .. `2026-11-25`，UTC）；实际回填窗口调整为 1-2 个月（优先 `2025-11-26` 起 42-60 天，按磁盘情况封顶）；批处理冒烟窗口 `2026-11-23` .. `2026-11-25`
> 约束：不改 `native-vm-singleton`；不改 `docs/superpowers/**`；不引入 K8s/Helm/NFS/S3 数仓；不推送 origin；本地 sudo 先询问；VM 内 sudo 用 `echo admin | sudo -S -p ''`。

## 0. 已确认决策

- [x] 数据集全量 365 天：31.1 亿行 / 89.18 GB parquet（events 16.92 亿 / 64.3 GB；ad_impressions 11.61 亿 / 17.6 GB；orders 5,940 万 / 2.50 GB；order_items 1.49 亿 / 2.69 GB；ad_clicks 3,192 万 / 1.40 GB；reviews 1,699 万 / 0.60 GB）。
- [x] 先用 `2026-11-23` .. `2026-11-25` 三天做批处理冒烟，验证 7 个 batch stage、ADS 入 MySQL、API/前端 200。
- [x] 全量 365 天全层持久化不可行：全表 ODS+DWD 约 247 GB 逻辑 / 494 GB 物理（rep=2）；仅 events 约 176 GB / 352 GB。
- [x] 采用“分块回填 + 分层短期保留”：ODS/DWD 只作 staging，ADS 入 MySQL 后删 ODS/DWD；持久保留 ADS、留存/画像状态、日粒度榜单聚合、维表、checkpoint。
- [x] 新分支名：`feat/chunked-backfill`（明确表达“分块回填”，不使用 mode b）。
- [x] 批处理窗口固定为 `2026-11-23` .. `2026-11-25`；Flink cancel 用 `PATCH /jobs/{jid}?mode=cancel`；Kafka 压缩 GZIP；HDFS authority `hdfs://n1:9000`。
- [x] HBase 只使用 N1+N3 quorum ZK（`n1,n3`）；N2 standalone ZK 归 Kafka；HBase CF 压缩用 `NONE`；`init-hbase.sh` 用 `exists(name)`。
- [x] analytics API 与 Redis 同机 N1，`REDIS_HOST=127.0.0.1`；JDK17 + `-Xmx512m`。
- [x] 2026-12-08：EX_DISK 反复被 VM qcow2（HDFS/YARN/日志落盘）涨满导致 VM 暂停；三台 VM 已压缩缩容（n1 56G->28G，n2 53G->39G，n3 54G->39G，EX_DISK 恢复 40G 可用）。**365 天全量回填暂停，目标窗口收缩为 1-2 个月（42-60 天封顶）**，避免再次打满磁盘。

## 1. 现状检查结论

### 数据集
- 365 天：`2025-11-26` .. `2026-11-25`，UTC。
- 表：users(1,000,000)、restaurants(20,945)、menu_items(418,975)、orders(59,408,526)、order_items(148,523,988)、reviews(16,987,444)、ad_impressions(1,161,395,367)、ad_clicks(31,918,629)、events(1,692,021,160，按 `event_date` 分区)。
- 文件：`parquet/`（`events/event_date=...`，zstd parquet）、`parquet.sql`、`DATA_DICTIONARY.md`、`COLUMN_MAPPING.md`、`manifest.json`、`splits/`、`sample/`。

### 单日估算
- events 4.64M 行 / 176 MB parquet，ODS 178 MB，DWD `dwd_event` 304 MB。
- ad_impressions 3.18M / 48 MB；orders 163K / 6.9 MB；order_items 407K / 7.4 MB；ad_clicks 87K / 3.8 MB；reviews 46.5K / 1.6 MB。

### VM 现状
- N1 `192.168.122.31`：MySQL/Redis/Hive Metastore/HDFS NN+DN/YARN RM+NM/analytics-api/nginx；`/data/dining-user-behavior` 只读数据集；`/home/admin1/db-course` 源码与 fat jar；无 Node、无 Flume。
- N2 `192.168.122.32`：ZK/Kafka/Flink standalone JM+TM/HBase RegionServer/HDFS DN/YARN NM；Flink `1.13.6` / JDK 8；`/home/admin1/flink`、`/home/admin1/hadoop-3.3.6`。
- N3 `192.168.122.33`：ZK/HBase HMaster+RegionServer/HDFS DN/YARN NM。
- 旧镜像与旧项目产物保留，未经明确同意不删。

### 空间
- HDFS 剩余 ~108 GB；宿主 EX_DISK 剩余 ~27 GB；N1 root 剩余 ~25 GB。
- qcow2：N1 ~53G/56.7G、N2 ~24G/25.3G、N3 ~21G/21.8G；重作业前后必须检查。

## 2. 目标架构

| 主机 | 角色 |
|---|---|
| N1 192.168.122.31 | MySQL, Redis, Hive Metastore, HDFS NN/DN, YARN RM/NM, analytics-api, analytics-frontend(nginx) |
| N2 192.168.122.32 | ZooKeeper, Kafka, Flink standalone JM/TM, HDFS DN, YARN NM |
| N3 192.168.122.33 | ZooKeeper, HBase, HDFS DN, YARN NM |

- 存储：`hdfs://n1:9000`（仓库 `hdfs://n1:9000/warehouse`）；本地 `/data` 只读数据集。
- Serving 层只 HBase/Neo4j/Mongo；pipeline 保留 MySQL/Kafka/Flink/Spark/Hive/Redis/HDFS。
- 实时链路：回放器/NDJSON → Flume → Kafka `track-raw` → Flink（HBase `dim:id_map` 富化）→ HDFS `ods.track_stream` + Kafka `track-clean` + Redis + MySQL `t_rt_*`。

## 3. 执行阶段

### Phase 0 — 分支与骨架
- [x] 从 `origin/master` 创建本地 `vm-3host-master`。
- [x] 新增 `deploy/vm/`（env/hosts/init/cleanup/lib/schema + 作业脚本骨架）。
- [x] 新增 VM 作业脚本（`scripts/jobs/vm-run-stage.sh` / `vm-run-all.sh`）与 Hive DDL VM 渲染初始化（`deploy/vm/init-hive.sh`）。

### Phase 1 — VM 旧项目清理（备份后删）
- [x] N1 备份 `/opt/db-course`、旧 repo、nginx/systemd/env、MySQL 备份、HDFS 清单（`/home/admin1/backup/db-course-native-manual-2026-12-06-221548/`）。
- [x] 停旧 db-course/nginx 业务/dining/crowd/data-generator/遗留进程。
- [x] 删除旧项目代码/产物/systemd/nginx 业务配置（保留基础设施）。
- [x] MySQL：删除旧业务库与旧 hive_metastore（仅保留系统库）；`db_course_analytics`/metastore 重建。
- [x] HDFS：清理旧 `/db-course`、旧 warehouse/Hive 业务库、ml-100k、测试垃圾。
- [ ] Redis FLUSHALL（确认仅项目用途）；Kafka topics 重建；HBase 旧表清理。
- [x] N3/N2/N1 扫描并删除 mongo/neo4j 目录（不再需要）。

### Phase 2 — master VM 适配
- [x] 存储路径：Flink 默认参数已改为 VM HDFS/N1-N3；Spark 作业通过 VM 脚本传参；Hive DDL 用渲染脚本替换 warehouse 前缀。
- [x] 去 K8s 提交：新增 `vm-run-stage.sh`/`vm-run-all.sh`（spark-submit on YARN）。
- [x] Flink：`deploy/vm/submit-flink.sh`（standalone REST 提交）；kafka/mysql/redis/hbase/output 参数 VM 化。
- [x] Flume/replayer：Flume 1.9.0 安装在 N1 `/home/admin1/flume`；`deploy/vm/flume-track.conf` 用 `ByteArraySerializer`；`deploy/vm/start-flume.sh` 覆盖 `FLUME_JAVA_OPTS`；`scripts/jobs/vm-gen-replay.py` 从 parquet 生成 NDJSON，替代只认 CSV.gz 的 Node replayer。
- [x] analytics-api/frontend：VM env/nginx/systemd（N1:8081 + 静态页 200）。
- [x] MySQL/HBase/Kafka/Hive 初始化脚本。

### Phase 3 — 数据切片
- [x] 全量 365 天数据集已挂载 N1 `/data/dining-user-behavior`（parquet）。
- [x] 校验目录结构/日期窗口/ID 字符串；events 分区为 `event_date=YYYY-MM-DD`。
- [x] 3 天冒烟窗口 `2026-11-23` .. `2026-11-25` 已跑通。

### Phase 4 — 部署启动
- [x] 基础设施启动（ZK/HDFS/YARN/Hive/HBase/Kafka/MySQL/Redis）。
- [x] 初始化（MySQL/HBase/Hive/Kafka/HDFS dirs）。
- [x] 构建并部署 jars/frontend/api。
- [x] 先跑 3 天批处理；ADS 落 MySQL（overview 3、event 33、funnel 45、distribution 3546、retention 18、board_meta 5、dimension_meta 8；leaderboard/click_grid 为 0）。
- [x] 实时腿：Flume → Kafka `track-raw` → Flink 1.13（重建 jar）→ HDFS/Redis/MySQL；`t_rt_*` 有数据。
- [x] Flink RUNNING，`track_stream` 有事件日分区，`t_rt_*` 有数据。

### Phase 5 — 验收（当前分支）
- [x] 旧项目/旧库/mongo+neo4j 清理完成。
- [x] Hive 表 location 正确，3 天分区可查。
- [x] 7 个 batch stage 成功，ADS 落 MySQL。
- [x] `/api/health` 200，前端可访问，overview/events 返回真实 3 天数据。
- [x] Flink RUNNING，`track_stream` 有事件日分区，`t_rt_event_stats_*`/`t_rt_online_devices` 有数据。
- [x] `verify.sh` + 受影响构建/测试通过（6/6）。
- [x] 实时看板 `/api/analytics/overview/online` 返回非空。

### 实时腿验收记录（2026-12-07）
- N2 Flink standalone 重启，TM 内存 1536m、2 slots；作业 `40f77399906a2e19a07e347d4ebbf38f` RUNNING、parallelism 1、无异常。
- 回放 50k 事件：`track-raw` 累计 250k（含前次 200k），`track-clean` 增加 50k；Flume 1.9 用 `FLUME_JAVA_OPTS` 避免 OOM。
- MySQL：`t_rt_event_stats_daily` 10 行 / 50,000 事件；`t_rt_event_stats_hourly` 10 行 / 50,000；`t_rt_online_devices` 60 个分钟点 / 48,665 UV。
- HDFS：`/warehouse/ods/track_stream/dt=2026-11-25/part-0-0`（约 4.6 MB），旧 jar 遗留的 `/warehouse/ods/track_stream/20261207` 可忽略。
- `/api/analytics/overview/online` 200，返回 60 个分钟点；`/api/health`、前端、MySQL、HDFS、Kafka、Flink 全部通过 `verify.sh`。

## 4. 新分支 `feat/chunked-backfill`（365 天分块回填）

### 目标
- 在不扩磁盘的前提下，把 365 天 events（以及可选的订单/评价/广告）跑完。
- 每块只保留 staging 的 ODS/DWD，ADS 入 MySQL 后立即清理；持久保留 ADS、留存/画像状态、日粒度榜单、维表、checkpoint。
- 前端默认窗口锚定 ADS 实际数据范围 `[MIN(dt), MAX(dt)]`，避免默认 30 天大部分为空，也保证回填按历史顺序补数时每块落库即可见。

### 分阶段
- [x] **M0 — checkpoint/runner 骨架**
  - `deploy/vm/schema/analytics.sql` 增加 `etl_checkpoint`（`job_name`、`chunk_start`、`chunk_end`、`status`、`row_count`、`attempts`、`note`、`started_at`、`finished_at`、`updated_at`）。
  - 新增 `scripts/jobs/vm-run-chunked.sh`（按 7 天切块、串行执行、失败可重入）与 `vm-cleanup-chunk.sh`（删 ODS/DWD 分区）。
  - `--dry-run` 输出 chunk 计划并核对日期边界；同一 job 成功块自动跳过。
- [x] **M1 — events-only 7 天分块**
  - `dataset-to-ods(events)` → `dwd-build(event)` → `ads-build(overview,event)` → `ads-to-mysql` → 删 ODS/DWD。
  - 2025-11-26 .. 2025-12-02 实跑通过：`ads_overview_daily` 7 行、`ads_event_daily` 77 行；ODS/DWD 该窗口分区已清理；checkpoint `success`（DWD 行数 34,776,187，含派生 login 事件，高于 ODS 32,435,911 属预期）。
  - 幂等验证：同一命令重跑直接 `[skip]`，不重复计算。
  - 修复 `DatasetToOdsJob` 对账：分块模式只统计本次 dt 窗口，避免表内其它天（如 3 天冒烟分区）导致行数对不上。
- [ ] **M2 — 订单/评价**
  - `DatasetToOdsJob` 的 orders/order_items/reviews 增加日期过滤（当前平铺 parquet 全量读）。
  - 补 `funnel`/`distribution`/`leaderboard` 的 chunk 逻辑。
  - [x] events 分块管道从第 3 块起加入 `dws-build(user_daily)`，`dws_user_daily` 按 dt 持久保留；cleanup 仍只删 ODS/DWD。
  - [x] `AdsBuildJob` 新增 `--lookback-from`：分布表分批判量时，30 天窗口可以回溯到本批起点之前。
  - [x] 新增 `scripts/jobs/vm-finalize-distribution.sh`：回填结束后补建缺失的 `dws_user_daily`，再按 7 天批次重算 `ads_distribution` 并写入 MySQL。
  - [x] events 分块管道补入 `funnel`（dwd-build event,funnel + ads-build overview,event,funnel），cleanup 含 `dwd.dwd_funnel_step`；`dataset-to-ods` 改为本机 local 执行避免 N2/N3 读不到 `/data`。
- [ ] **M3 — 最终快照**
  - `dws_user_profile`/`dws_user_retention` 改为从 `dws_user_daily` 全量重算（删除 DWD 前必须完成）。
  - 最后跑 `ads-build(retention,meta)`；`ads_leaderboard` week/month 从日粒度聚合统一算。
  - 回填完成后执行 `vm-finalize-distribution.sh`（先 dry-run 核对缺失日期和批次）。
- [ ] **M4 — 广告（可选）**
  - 广告曝光/点击分块与热力图 ADS。
- [ ] **M5 — 365 天后台回填 + 默认窗口修正**
  - 后台串行回填 365 天，记录 checkpoint；失败从最近成功块续跑。
  - [x] 前端默认窗口改为 ADS 实际数据范围（`QueryWindow` 新增 `availableFrom/availableTo`；`AdsQueryService.window` 读取 `MIN/MAX(dt)`）。
  - [x] 每块清理后主动失效 `analytics:*` Redis 缓存（`vm-cleanup-chunk.sh`），新块不必等 5 分钟 TTL。

### 空间/时间预算
- 7 天 chunk 峰值约 9.5 GB 物理；10 天约 13.5 GB；30 天约 41 GB。
- 持久 `dws_user_daily` 约 3 GB 逻辑 / 6 GB 物理；`restaurant_daily` 约 0.5 GB / 1 GB。
- 365 天 events-only 约 47 小时；加订单约 60 小时；加广告约 90~100 小时。
- HDFS 当前剩 108 GB，按 7 天块 + 立即清理可控制在安全范围。

## 5. 风险
- 实时腿回放器：Node 未安装且只认 CSV.gz；已用 `scripts/jobs/vm-gen-replay.py` 从 parquet 生成 NDJSON 替代；Flume 1.9 的 `FLUME_JAVA_OPTS` 与 KafkaSink `ByteArraySerializer` 两个坑已记录在配置/脚本中。
- 删除 ODS/DWD 前若未重算 `dws_user_profile`/`dws_user_retention`，留存/画像会缺数据。
- `ads_leaderboard` 的 week/month 跨 chunk，必须日粒度聚合后再统一算。
- 6 GB×3 VM 资源紧张：Flink/Spark 并行度 1-2，限制内存。
- 磁盘：HDFS 108 GB、EX_DISK 27 GB、N1 root 25 GB；重作业前后必须检查。
- 旧镜像/旧 qcow2 未清理，不能靠“删镜像”解决空间。
- **N1 root 磁盘（57 GB）是分块回填的最大硬约束**：Spark/YARN 的 shuffle spill 默认落在 `/home/admin1/hadoop-tmp/nm-local-dir`，7 天 DWD 块峰值约 17~18 GB；叠加 HDFS DataNode 写入后曾把 root 推到 90%，触发 NodeManager 判 UNHEALTHY 并杀掉 AM。M1 期间已把 `anaconda3`、`backup`、`downloads`、`node-v20` 搬到 `/data/admin1-offload` 并留软链，root 空闲回到 ~35 GB。**全量回填前应把 `yarn.nodemanager.local-dirs`（及 `log-dirs`）迁到 `/data`**，否则每块都可能复现。
- `/data` 是独立 234 GB 磁盘（当前约 77 GB 已用），可用于 YARN local dir、Spark 临时目录与离线搬运，不要与 root 混用。

## 6. 进度记录
- 2026-12-06：完成 VM/HDFS/数据集元数据检查；确认 3 天冒烟方案；开始执行。
- 2026-12-07：3 天批处理全阶段成功；ADS 入 MySQL；analytics-api/frontend 200；`init-hbase.sh` 修复提交（`17b8178`）；开始补实时腿（Flink/Kafka/Flume/NDJSON）。
- 2026-12-07：实时腿验收完成。重建 Flink jar（旧 jar 的 `RedisCounterSink` 硬编码 `n2`）；N1 Redis 绑定 `192.168.122.31`；N2 TM 重启并调至 1536m；50k NDJSON 经 Flume → Kafka → Flink，`t_rt_*`、HDFS `track_stream`、`/api/analytics/overview/online` 均验证；`verify.sh` 6/6。
- 2026-12-08：实时腿收尾提交，创建 `feat/chunked-backfill`，开始 M0/M1。
- 2026-12-08：M0/M1 完成。首次 M1 在 ODS 对账失败：`count(*)` 统计了整表，把 3 天冒烟的 2026-11-23..25 分区也算进来（46,339,925 vs 窗口期望 32,435,911）。改为按 dt 窗口过滤后重跑通过。DWD 阶段又因 N1 root 被 shuffle spill 推到 90% 被判 UNHEALTHY、AM 被杀；搬迁 `anaconda3/backup/downloads/node-v20` 到 `/data` 后重跑，DWD/ADS 全部成功，ODS/DWD 分区清理完成，checkpoint `success`。
- 2026-12-08：修复“前端只看到 3 天”。根因是 API 默认窗口按服务器“昨天往前 30 天”，只覆盖 2026-11-23..25，M1 的 2025-11-26..12-02 落在窗口外。改为默认 `[MIN(dt), MAX(dt)]`，`/api/analytics/overview` 默认返回 10 天（7 天 M1 + 3 天冒烟）；`vm-cleanup-chunk.sh` 增加 `analytics:*` 缓存失效。365 天回填仍在后台运行（chunk 2 `2025-12-03..12-09`）。
- 2026-12-08：chunk 2（2025-12-03..12-09）成功，DWD 34,788,415 行。为补齐分布口径，暂停 runner，把 `dws-build(user_daily)` 加入 events 分块管道后重启（chunk 1/2 `[skip]`，chunk 3 重跑）。`dws_user_daily` 持久保留；`ads_distribution` 不放进每块，等回填结束后由 `vm-finalize-distribution.sh` 补建缺失 dws（当前检测到 2025-11-26..12-09 共 14 天）并分批重算。`AdsBuildJob` 增加 `--lookback-from`，避免批次首日 30 天窗口被截断。
- 2026-12-08：chunk 3（2025-12-10..12-16）用新管道跑通：`dataset-to-ods → dwd-build → dws-build → ads-build → ads-to-mysql → cleanup`；`dws_user_daily` 新增 7 个分区，ODS/DWD 仍被清理；overview/event 累计 24 天。chunk 4 继续后台运行。
- 2026-12-08：VM 重启后恢复服务；发现 analytics 默认 root/root 导致 503（已用 dbcourse 账号重启）。`vm-run-stage.sh` 改为 dataset-to-ods 走 `local[4]`（/data 仅 N1 USB 挂载，YARN executor 在 N2/N3 读不到本地 parquet 是 finalize/events-365d 失败根因）。取消 finalize 独立链路，改为统一 catchup：`events-catchup-20251216` 用 `dataset-to-ods(events) -> dwd-build(event,funnel) -> dws-build(user_daily) -> ads-build(overview,event,funnel) -> ads-to-mysql` 重跑 11-26..12-16 三块，补齐缺失 dws + funnel；完成后自动续跑 `events-365d`（chunk 4+）。distribution/retention/leaderboard/click_grid 留待回填末尾统一算；订单链路 M2 单独做。
- 2026-12-08：`events-365d` 实际推进到 6 块成功（`2025-11-26..2026-01-06`，共 42 天），第 7 块 `2026-01-07..2026-01-13` running 时 EX_DISK 再次满导致 n1/n3 暂停、runner 中断。已将 n1/n2/n3 qcow2 压缩缩容（`qemu-img convert -c`）并清理 `~/Work` 中转文件；EX_DISK 恢复 40G 可用。VM 已重新启动，当前仅 MySQL 已拉起用于查 checkpoint。因磁盘无法支撑 365 天，后续回填窗口封顶 1-2 个月（以 60 天/`2025-11-26..2026-01-24` 为上限候选，按实际空间再收缩）；不再继续跑 365 天。
