# 原生 VM 部署（无容器）

## 地址与资源

| 节点 | IP | 常驻服务 | 堆/限额 |
|------|----|----------|---------|
| N1 | 192.168.122.31 | NameNode 640m、DataNode 384m、NM 192m、RM 384m、MySQL、Hive Metastore 320m、ZK 128m、dining-api 320m、crowd-api 384m、nginx | YARN NM 1024m |
| N2 | 192.168.122.32 | DataNode 384m、NM 192m、ZK 128m、Kafka 384m、Redis 96m、HBase Master 384m、HBase RS 768m、Flink JM 384m、Flink TM 512m | YARN NM 1536m |
| N3 | 192.168.122.33 | DataNode 384m、NM 192m、ZK 128m、HBase RS 768m、Neo4j 768m、MongoDB 384m | YARN NM 1536m |

每 VM 4 vCPU / 6144 MiB。**不要**采用分时启停——所有服务必须同时常驻。N2 余量最小，OOM 时先给 N2 加 1 GiB。

SSH / 数据库凭据统一放在仓库根目录的 `.env`（已被 git 忽略）。首次使用：
`cp .env.example .env` 并填入本机集群的用户名与密码。下面的 `$VM_USER` / `$VM_PASSWORD`
均来自该文件。部署脚本通过 `lib.sh` 自动加载，无需手动 source。

## 一次性安装

在**本地机器**执行（脚本在 N1 上执行的部分会自行 ssh）：

```bash
source .env
bash deploy/native/sync.sh
bash deploy/native/install.sh        # 下载并安装 ZK/Kafka/HBase/Flink/Neo4j/Mongo/Redis/nginx/Node
bash deploy/native/configure.sh      # 写配置到各节点
bash deploy/native/init-mysql.sh     # N2/N3 停 MySQL；N1 建库/用户
bash deploy/native/install-services.sh
bash deploy/native/start-all.sh
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/deploy/native/build.sh'
bash deploy/native/verify.sh
```

`install.sh` 下载量约 1 GB，`archive.apache.org` 可达；已下载的文件会跳过。

## 构建与运行链路

```bash
source .env   # 加载 VM_USER / VM_PASSWORD

# 本地改完代码后
bash deploy/native/sync.sh
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/deploy/native/build.sh'

# 跑全链路（顺序：Hive DDL → 维表 → Flink → 数据生成 → Kafka→ODS → DWD → 标签 → 人群 → 图 → ALS → 图扩展 → 缓存预热）
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/scripts/run-all.sh'

# 单独跑一个作业
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/scripts/jobs/crowd-compute-crowd_compute.sh'
```

作业脚本来自原 `scripts/dolphinscheduler-orchestrate.py` 的 `rawScript`，已改为本地 JAR 路径、`n1:9000`、2×768m Spark 执行器、Flink parallelism 2。

## 初始化数据

建 Hive 表：`scripts/jobs/init-hive-tables-init_hive.sh`。
初始化 HBase 命名空间：`config/hbase-create.txt`。
Neo4j / Mongo 初始化脚本分别在 `config/neo4j-constraints.cypher` 和 `config/mongodb-init.js`。

## 停止

```bash
bash deploy/native/stop-all.sh
```

## 注意事项

- HDFS authority 始终是 `hdfs://n1:9000`，不要用 IP 或 `0.0.0.0` 作为客户端 authority。
- HBase 表统一 `crowd:crowd_packet`，作业和 API 必须一致；不要设 `HBASE_NAMESPACE=default`。
- 外部访问用 `192.168.122.31/32/33`；本地机器不改 hosts 文件。
- 数据生成使用小 profile（`demo`）做演示，N2 余量有限。
