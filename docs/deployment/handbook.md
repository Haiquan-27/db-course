# 原生 VM 部署手册

## 1. 环境前提

- 3 台 Ubuntu 20.04.6 VM，4 vCPU / 6144 MiB RAM（可用约 5929 MiB）。
- SSH 用户 `admin1` / 密码 `admin`，sudo 密码 `admin`。
- 所有服务同时常驻，不采用分时启停。N2 余量最小，OOM 时优先加 1 GiB。
- 本地开发机只使用 `192.168.122.31/32/33`，不改本地 `/etc/hosts`。

## 2. 安装（仅首次）

在本地 Fedora 项目根目录执行。凭据集中在仓库根目录 `.env`（gitignored）——首次先
`cp .env.example .env` 并填入用户名/密码，再 `source .env`：

```bash
source .env
bash deploy/native/sync.sh                    # 源码同步到 N1
bash deploy/native/install.sh                 # 下载安装 ZK/Kafka/HBase/Flink/Neo4j/Mongo/Redis/nginx/Node
bash deploy/native/configure.sh               # 写各节点配置与堆参数
bash deploy/native/init-mysql.sh              # N2/N3 停 MySQL；N1 建库与用户
bash deploy/native/install-services.sh        # systemd 单元 + nginx 站点
bash deploy/native/start-all.sh               # 启动所有服务
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/deploy/native/build.sh'
bash deploy/native/verify.sh                  # 冒烟验证
```

`install.sh` 下载约 1 GB；重复运行会跳过已存在文件。

## 3. 服务分布与内存

| 节点 | 服务 | 堆 / 限额 |
|------|------|-----------|
| N1 | NameNode 640m、DataNode 384m、NM 192m、RM 384m、MySQL、HMS 320m、ZK 128m、dining-api 320m、crowd-api 384m、nginx | YARN 1024m |
| N2 | DataNode 384m、NM 192m、ZK 128m、Kafka 384m、Redis 96m、HBase Master 384m、HBase RS 768m、Flink JM 384m、TM 512m | YARN 1536m |
| N3 | DataNode 384m、NM 192m、ZK 128m、HBase RS 768m、Neo4j 768m、Mongo 384m | YARN 1536m |

Java 版本：应用（dining/crowd）用 JDK 17；Hadoop/Hive/Spark/Flink/HBase/Kafka/ZK 用 JDK 8；Neo4j 5 用 JDK 17。

## 4. 构建

在 N1 上构建（本地无 Java/Maven）：

```bash
bash deploy/native/sync.sh
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/deploy/native/build.sh'
```

`build.sh` 会 `mvn -DskipTests package`，收集 4 个 JAR 到 `/opt/db-course/jars/`，构建两个前端到 `/opt/db-course/`，并把 Spark/Flink JAR 上传到 HDFS `/db-course/jars/`。

## 5. 跑数据链路

`scripts/run-all.sh` 串行执行 15 个作业（无调度器）。顺序：

1. Hive DDL、维表初始化
2. Flink 实时 ETL（常驻流作业）
3. 数据生成（daemon）
4. Kafka → ODS → DWD → 用户标签
5. 人群包计算 → Neo4j 图构建 → ALS 推荐 → 图扩展
6. 缓存预热

```bash
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/scripts/run-all.sh'
```

单作业示例：

```bash
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/scripts/jobs/crowd-compute-crowd_compute.sh'
```

## 6. 初始化数据

- Hive 表：`scripts/jobs/init-hive-tables-init_hive.sh`
- HBase：`config/hbase-create.txt`（`crowd` 命名空间 + `crowd:crowd_packet`）
- Neo4j：`config/neo4j-constraints.cypher`
- MongoDB：`config/mongodb-init.js`

## 7. 停止与重启

```bash
bash deploy/native/stop-all.sh
bash deploy/native/start-all.sh
```

应用服务也可用 systemd 单独管理：`sudo systemctl restart dining-api crowd-api nginx`。

## 8. 验证清单

| 检查 | 期望 |
|------|------|
| `http://192.168.122.31:9870` | HDFS NameNode UI |
| `http://192.168.122.31:8088` | YARN UI |
| `http://192.168.122.32:8081` | Flink UI |
| `http://192.168.122.33:7474` | Neo4j Browser |
| `http://192.168.122.31:8080/api/health` | dining-api UP |
| `http://192.168.122.31:8081/api/health` | crowd-api UP |
| `http://192.168.122.31:8082` / `:8083` | 两个前端 |

## 9. 故障处理

- **OOM**：先看 `free -m`，优先给 N2 加 1 GiB；确认 YARN NM 内存没有超过规划值。
- **HBase 表找不到**：确认 `hbase.zookeeper.quorum=n1,n2,n3`，`crowd:crowd_packet` 存在，且没有设置 `HBASE_NAMESPACE=default`。
- **Spark 提交失败**：确认 `hdfs://n1:9000/db-course/jars/` 下有最新 JAR，`HADOOP_CONF_DIR` 正确。
- **Flume**：使用 `config/flume-track.conf`，TAILDIR → Kafka `n2:9092`，topic `track-raw`。
