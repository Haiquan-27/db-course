# 中间件连接串清单

> 公用层与学生层各中间件的连接串参考。**关键规则**：Spark/Flink driver 运行在公用 YARN，连接学生 ns 服务**必须用 FQDN**。

---

## 1. 公用层连接串（FQDN）

公用层部署在命名空间 `bigdata-infra-mxk`，全租户共享。集群 DNS 后缀为 `ssp.local`（FQDN 形式 `<svc>.<ns>.svc.sspu.local`）。

| 组件 | 地址 | 连接示例 |
|------|------|----------|
| HDFS NameNode | `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000` | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/` |
| YARN ResourceManager | `10.100.1.114:8032` | `spark-submit --master yarn --deploy-mode cluster --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032` |
| Kafka bootstrap | `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` | `--bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` |
| HBase ZooKeeper quorum | `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181` | `--conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local` |
| HBase znode parent | `/hbase` | `--conf spark.hadoop.zookeeper.znode.parent=/hbase` |
| DolphinScheduler API | `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler` | `DS_URL` 环境变量；UI 浏览器访问同地址 |

---

## 2. 学生层连接串

学生层部署在命名空间 `db-course-<id>`。连接方式取决于**调用方所在位置**：

- **应用 Pod**（dining-api / crowd-api，同在学生 ns）→ 用**短名**（`mysql-svc:3306`）。
- **Spark/Flink on YARN**（driver 在公用 YARN，不在学生 ns）→ **必须用 FQDN**（`mysql-svc.db-course-<id>.svc.sspu.local:3306`）。

| 服务 | 应用 Pod（同 ns 短名） | Spark/Flink on YARN（FQDN） | 完整连接示例（FQDN） |
|------|------------------------|------------------------------|----------------------|
| MySQL | `mysql-svc:3306` | `mysql-svc.db-course-<id>.svc.sspu.local:3306` | `jdbc:mysql://mysql-svc.db-course-<id>.svc.sspu.local:3306/db_course_dining_<id>?useSSL=false&serverTimezone=Asia/Shanghai` |
| Redis | `redis-svc:6379` | `redis-svc.db-course-<id>.svc.sspu.local:6379` | `redis://redis-svc.db-course-<id>.svc.sspu.local:6379` |
| MongoDB | `mongodb-svc:27017` | `mongodb-svc.db-course-<id>.svc.sspu.local:27017` | `mongodb://mongodb-svc.db-course-<id>.svc.sspu.local:27017` |
| Neo4j (Bolt) | `neo4j-svc:7687` | `neo4j-svc.db-course-<id>.svc.sspu.local:7687` | `bolt://neo4j-svc.db-course-<id>.svc.sspu.local:7687` |
| Hive Metastore (Thrift) | `hive-metastore-svc:9083` | `hive-metastore-svc.db-course-<id>.svc.sspu.local:9083` | `thrift://hive-metastore-svc.db-course-<id>.svc.sspu.local:9083` |
| dining-api | `dining-api-svc:8080` | `dining-api-svc.db-course-<id>.svc.sspu.local:8080` | `http://dining-api-svc.db-course-<id>.svc.sspu.local:8080` |
| crowd-api | `crowd-api-svc:8081` | `crowd-api-svc.db-course-<id>.svc.sspu.local:8081` | `http://crowd-api-svc.db-course-<id>.svc.sspu.local:8081` |

---

## 3. 命名派生总表

学生 id（如 `t01`）派生出全部租户资源名：

| 资源 | 派生规则 | 示例（id=`t01`） |
|------|----------|------------------|
| Namespace | `db-course-<id>` | `db-course-t01` |
| HDFS 根 | `/db-course/<id>/` | `/db-course/t01/` |
| MySQL 库（dining） | `db_course_dining_<id>` | `db_course_dining_t01` |
| MySQL 库（crowd） | `db_course_crowd_<id>` | `db_course_crowd_t01` |
| MySQL 库（hive metastore） | `hive_metastore_<id>` | `hive_metastore_t01` |
| Kafka topic | `track-raw-<id>` | `track-raw-t01` |
| HBase 标签表 | `crowd:<id>_tag` | `crowd:t01_tag` |
| HBase 人群包表 | `crowd:<id>_packet` | `crowd:t01_packet` |
| Neo4j db | 默认 `neo4j`（独立实例） | `neo4j` |
| DolphinScheduler project | `db-course-<id>` | `db-course-t01` |

---

## 4. spark-submit 完整模板

提交到公用 YARN，连接学生 hive/mysql + 公用 hdfs/hbase/kafka。把 `<id>` 替换为学生 id（如 `t01`），`<yourpkg>`/`<YourJob>`/`<your>-spark.jar` 替换为实际值：

```bash
spark-submit --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032 \
  --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000 \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore-svc.db-course-<id>.svc.sspu.local:9083 \
  --conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local \
  --conf spark.hadoop.zookeeper.znode.parent=/hbase \
  --conf spark.sql.warehouse.dir=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/hive-warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --class com.<yourpkg>.<YourJob> \
  hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/jars/<your>-spark.jar \
  --dt $(date +%Y%m%d) \
  --mysql-url "jdbc:mysql://mysql-svc.db-course-<id>.svc.sspu.local:3306/db_course_dining_<id>?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<id>
```

> **注意**：因 spark driver 在公用 YARN，连学生 ns 服务（mysql/hive-metastore）**必须用 FQDN**，短名会解析失败。

---

## 5. flink-run 完整模板

提交到公用 YARN（`-m yarn-cluster`），jar 必须先放到 HDFS（`/db-course/<id>/jars/`）：

```bash
export HADOOP_CONF_DIR=/opt
flink run -m yarn-cluster -d -p 4 -yjm 1024 -ytm 2048 -yqu root.default \
  -c com.<yourpkg>.<YourFlinkJob> \
  /db-course/<id>/jars/<your>-flink.jar \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<id> \
  --output-path hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/warehouse
```

参数说明：

- `-m yarn-cluster`：提交到公用 YARN，driver/AM 在 YARN 上启动。
- `-d`：detached 模式，提交后立即返回。
- `-p 4`：并行度 4。
- `-yjm 1024 -ytm 2048`：JobManager 1024MB / TaskManager 2048MB。
- `-yqu root.default`：YARN 队列。
- `HADOOP_CONF_DIR`：容器内 Hadoop 配置目录（提供 `core-site.xml`/`hdfs-site.xml`/`yarn-site.xml`）。

---

Co-Authored-By: Claude <noreply@anthropic.com>
