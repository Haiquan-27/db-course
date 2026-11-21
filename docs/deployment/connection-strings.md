# 连接串与地址（原生 VM 部署）

## 节点与用途

| 节点 | 内部主机名 | 外部 IP | 用途 |
|------|-----------|---------|------|
| N1 | `n1` | `192.168.122.31` | MySQL、Hive Metastore、HDFS NameNode、YARN RM、两个 Spring Boot API、nginx 前端 |
| N2 | `n2` | `192.168.122.32` | Kafka、ZooKeeper、Redis、HBase Master/RS、Flink |
| N3 | `n3` | `192.168.122.33` | ZooKeeper、HBase RS、Neo4j、MongoDB |

集群内部统一用 `n1/n2/n3`（三台 VM 的 `/etc/hosts` 已配置）。本地 Fedora 只使用 `192.168.122.*` IP，**不改本地 `/etc/hosts`**。HDFS 客户端 authority 固定 `hdfs://n1:9000`，绝不使用 IP 或 `0.0.0.0`。

## 连接串对照

| 组件 | 连接串 |
|------|--------|
| MySQL（业务库） | `jdbc:mysql://n1:3306/db_course_dining?useSSL=false&allowPublicKeyRetrieval=true` |
| MySQL（人群库） | `jdbc:mysql://n1:3306/db_course_crowd?useSSL=false&allowPublicKeyRetrieval=true` |
| Hive Metastore MySQL | `jdbc:mysql://n1:3306/hive_metastore?createDatabaseIfNotExist=true&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC` |
| Hive Metastore | `thrift://n1:9083` |
| HDFS | `hdfs://n1:9000` |
| YARN ResourceManager | `n1:8032`（调度），Web UI `http://192.168.122.31:8088` |
| Kafka bootstrap | `n2:9092` |
| ZooKeeper | `n1:2181,n2:2181,n3:2181` |
| Redis | `n2:6379` |
| HBase ZK quorum | `n1,n2,n3`（znode parent `/hbase`） |
| HBase 表 | `crowd:crowd_packet`（作业与 API 一致，**不要**用 `default`） |
| Neo4j | `bolt://n3:7687`，Browser `http://192.168.122.33:7474` |
| MongoDB | `mongodb://n3:27017` |
| Flink REST / JobManager | `n2:8081` |
| dining-api | `http://n1:8080`，前端入口 `http://192.168.122.31:8082` |
| crowd-api | `http://n1:8081`，前端入口 `http://192.168.122.31:8083` |
| Hive  warehouse | `/user/hive/warehouse`（`hdfs://n1:9000/user/hive/warehouse`） |

## 作业脚本中的关键参数

`scripts/jobs/*.sh` 已经使用上述地址。运行前确认：

- `HADOOP_CONF_DIR=/home/admin1/hadoop-3.3.6/etc/hadoop`，`JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64`（大数据组件）。
- Spark：`--master yarn`，driver `768m`，executor `768m × 2`，`--num-executors 2`，执行器分布在 N2/N3。
- Flink：`-m n2:8081`，parallelism `2`，Kafka bootstrap `n2:9092`，Redis `n2:6379`。
- JAR 路径：本地 `/opt/db-course/jars/*.jar`；Spark/Flink 提交使用 HDFS 上的 `/db-course/jars/*.jar`。
- 数据生成器：`--api-base http://n1:8080`。

## 不使用的内容

- Docker / Compose / Dockerfile / Helm / K8s / CI（`GitLab CI`）/ DolphinScheduler 已全部移除。
- 学生 ID（`X-Student-Id` / `--student-id`）、按学生建库建表、后端切换、对比压测均不存在。
