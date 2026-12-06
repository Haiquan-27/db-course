# VM 3-Host Master 适配计划（本地执行）

> 状态：执行中  
> 分支基线：`origin/master` (`365418dcf130b161287b61fff896ec734f7227f9`)  
> 目标分支：`vm-3host-master`（仅本地，不推送）  
> 数据窗口：连续 3 天（`D1-D3`，以实际放置到 `/data` 的分区为准；默认按 3 天验证趋势）  
> 约束：不改 `native-vm-singleton`；不引入 K8s/Helm/NFS/S3 数仓；不推送远端；旧项目代码/旧业务库清理前先备份。

## 0. 已确认决策

- [x] 检查 Kaggle `jacksonxiu/dining-user-behavior` 元数据（不下载 70.59G 全量）。
- [x] 使用 **3 天**切片数据验证，确保图表可见趋势。
- [x] 现有 HDFS 数据不可复用（仅旧 `track_event/t_order` 等小量旧链路数据）。
- [x] 主机服务分布按既定方案。
- [x] 旧数据库全部移除（系统库保留；先备份）。
- [x] N3 `mongo/neo4j` 目录移除（无用）。
- [x] 新分支暂不推送，本地完整验证。

## 1. 现状检查结论

### Kaggle 数据集（API 元数据）
- 70,589,376,825 bytes（约 70.59GB Parquet 包）；89.2GB gz CSV / 682.3GB 解压。
- 365 天：2025-11-26 .. 2026-11-25，UTC。
- 表：users(1,000,000)、restaurants(20,945)、menu_items(418,975)、orders(59,408,526)、order_items(148,523,988)、reviews(16,987,444)、ad_impressions(1,161,395,367)、ad_clicks(31,918,629)、events(1,692,021,160, 按 `event_date` 分区)。
- 文件：`parquet/`、`parquet.sql`、`DATA_DICTIONARY.md`、`COLUMN_MAPPING.md`、`manifest.json`、`splits/`、`sample/`。

### VM 现状
- N1 `192.168.122.31`：MySQL/nginx 运行过；Hadoop/Hive 已安装；存在 `/home/admin1/db-course`(旧分支)、`/opt/db-course`(旧 jar/前端/data-generator)；HDFS 有旧数据（`/warehouse/ods/track_event/20261121`、旧 hive warehouse db、`/db-course/jars`、`/input/ml-100k`）；无 `/data`。
- N2 `192.168.122.32`：有 hadoop/kafka/flink/hbase/zk 目录，无 mongo/neo4j。
- N3 `192.168.122.33`：有 hadoop/hbase/hive/zk 目录；有 `mongodb`/`mongo-data`/`neo4j`（待删除）。

### 复用结论
- 复用：基础设施安装与 VM。
- 不复用：旧业务 HDFS/Hive/MySQL 数据、旧 jar/前端/代码部署、mongo/neo4j。

## 2. 目标架构

| 主机 | 角色 |
|---|---|
| N1 192.168.122.31 | MySQL, Redis, Hive Metastore, HDFS NN/DN, YARN RM/NM(按现有), analytics-api, analytics-frontend(nginx) |
| N2 192.168.122.32 | ZooKeeper, Kafka, Flink standalone JM/TM, Flume, dataset-replayer, HDFS DN, YARN NM |
| N3 192.168.122.33 | HBase, HDFS DN, YARN NM, Spark Thrift Server(可选) |

存储：`hdfs://n1:9000`（仓库 `hdfs://n1:9000/warehouse`）；本地 `/data` 只读数据集切片；checkpoint/savepoint 在 HDFS。

## 3. 执行阶段

### Phase 0 — 分支与骨架
- [x] 从 `origin/master` 创建本地 `vm-3host-master`。
- [x] 新增 `deploy/vm/`（env/hosts/init/cleanup/lib/schema + 作业脚本骨架，待继续补齐 start/stop/verify/systemd/README）。
- [x] 新增 VM 作业脚本（`scripts/jobs/vm-run-stage.sh` / `vm-run-all.sh`）与 Hive DDL VM 渲染初始化（`deploy/vm/init-hive.sh`）。

### Phase 1 — VM 旧项目清理（备份后删）
- [x] N1 备份 `/opt/db-course`、旧 repo、nginx/systemd/env、MySQL 备份、HDFS 清单（`/home/admin1/backup/db-course-native-manual-2026-12-06-221548/`）。
- [x] 停旧 db-course/nginx 业务/dining/crowd/data-generator/遗留进程。
- [x] 删除旧项目代码/产物/systemd/nginx 业务配置（保留基础设施）。
- [x] MySQL：删除旧业务库与旧 hive_metastore（仅保留系统库）；`db_course_analytics`/metastore 重建待 init 脚本执行。
- [x] HDFS：清理旧 `/db-course`、旧 warehouse/Hive 业务库、ml-100k、测试垃圾；master 目录重建待 `init-hdfs.sh`。
- [ ] Redis FLUSHALL（确认仅项目用途）；Kafka topics 重建；HBase 旧表清理。
- [x] N3/N2/N1 扫描并删除 mongo/neo4j 目录（不再需要）。

### Phase 2 — master VM 适配
- [~] 存储路径：Flink 默认参数已改为 VM HDFS/N1-N3；Spark 作业通过 VM 脚本传参（代码本身保持参数化），Hive DDL 用渲染脚本替换 warehouse 前缀。
- [x] 去 K8s 提交：新增 `vm-run-stage.sh`/`vm-run-all.sh`（spark-submit on YARN）。
- [ ] Flink：standalone REST 提交脚本；默认 kafka/output/checkpoint 参数 VM 化。
- [ ] Flume/replayer：VM 配置与 systemd。
- [ ] analytics-api/frontend：VM env/nginx/systemd。
- [ ] MySQL/HBase/Kafka/Hive 初始化脚本。

### Phase 3 — 3 天数据切片
- [ ] 准备连续 3 天切片到 N1 `/data`（维表全量 + events 3 天分区 + 事实表同窗口切片 + 元数据）。
- [ ] 校验目录结构/日期窗口/ID 字符串。

### Phase 4 — 部署启动
- [ ] 基础设施启动（ZK/HDFS/YARN/Hive/HBase/Kafka/MySQL/Redis）。
- [ ] 初始化（MySQL/HBase/Hive/Kafka/HDFS dirs）。
- [ ] 构建并部署 jars/frontend/api。
- [ ] 先跑 3 天批处理，再起 replayer+Flume+Flink。

### Phase 5 — 验收
- [ ] 旧项目/旧库/ mongo+neo4j 清理完成。
- [ ] Hive 表 location 正确，3 天分区可查。
- [ ] 7 个 batch stage 成功，ADS 落 MySQL。
- [ ] Flink RUNNING，track_stream 有事件日分区。
- [ ] `/api/health` 200，前端可访问，趋势图显示 3 天。
- [ ] `verify.sh` + 受影响构建/测试通过。

## 4. 风险
- `/data` 3 天切片未就绪会阻塞端到端验收。
- 6GB*3 VM 资源紧张：Flink/Spark 并行度 1-2，限制内存。
- MySQL/HDFS/Kafka/HBase 清理具破坏性：必须先备份。
- master 原生 VM 脚本缺失：需补齐部署层。

## 5. 进度记录

- 2026-12-06: 完成 VM/HDFS/数据集元数据检查，确认 3 天切片方案；开始执行。
