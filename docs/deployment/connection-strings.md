# 中间件连接串清单

> 公用层（共享）与学生层（私有）各中间件的连接串参考。**关键规则**：Spark/Flink driver 运行在公用 YARN，连接学生 ns 服务**必须用 FQDN**；学生 ns 中仅有私有 MongoDB / Neo4j。

---

## 1. 公用层连接串（FQDN，全租户共享）

公用层部署在命名空间 `bigdata-infra-mxk`，全集群共享。集群 DNS 后缀为 `ssp.local`（FQDN 形式 `<svc>.<ns>.svc.sspu.local`）。

| 组件 | 地址 | 连接示例 |
|------|------|----------|
| HDFS NameNode | `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000` | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<sso>/` |
| YARN ResourceManager | `10.100.1.114:8032` | `spark-submit --master yarn --deploy-mode cluster --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032` |
| Kafka bootstrap | `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` | `--bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` |
| HBase ZooKeeper quorum | `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181` | `--conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local` |
| HBase znode parent | `/hbase` | `--conf spark.hadoop.zookeeper.znode.parent=/hbase` |
| DolphinScheduler API | `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler` | `DS_URL` 环境变量；UI 浏览器访问同地址 |
| 公用 MySQL | `mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306` | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_<sso>?useSSL=false&serverTimezone=Asia/Shanghai` |
| 公用 Redis | `redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` | `redis://redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` |
| 共享后端 dining-api | `dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` | `http://dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` |

---

## 2. 多 crowd-api 数据库后端实例（公用层）

公用层部署 **4 个 crowd-api 实例**，每个激活一个 Spring `@Profile`，对应一种数据库后端。前端通过 `X-DB-Backend` header 由 nginx 路由（见 §3）。

| 数据库后端 | crowd-api 实例 | Spring Profile | Service（公用 ns 内短名） | Service 跨 ns FQDN |
|-----------|---------------|---------------|--------------------------|---------------------|
| HBase | `crowd-api-hbase` | `hbase` | `crowd-api-hbase-svc:8081` | `crowd-api-hbase-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| MySQL | `crowd-api-mysql` | `mysql` | `crowd-api-mysql-svc:8081` | `crowd-api-mysql-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| Neo4j | `crowd-api-neo4j` | `neo4j` | `crowd-api-neo4j-svc:8081` | `crowd-api-neo4j-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| Mongo | `crowd-api-mongo` | `mongo` | `crowd-api-mongo-svc:8081` | `crowd-api-mongo-svc.bigdata-infra-mxk.svc.sspu.local:8081` |

健康检查：

```bash
# 在公用 ns Pod 内
curl http://crowd-api-hbase-svc:8081/actuator/health
curl http://crowd-api-mysql-svc:8081/actuator/health
curl http://crowd-api-neo4j-svc:8081/actuator/health
curl http://crowd-api-mongo-svc:8081/actuator/health
```

> Neo4j / Mongo 后端默认连**公用**中间件；如需做"学生私有 vs 公用"对比，可改 crowd-api-neo4j / crowd-api-mongo 的环境变量指向学生 ns 的私有实例（见 §4 FQDN）。

---

## 3. 前端数据库后端切换（X-DB-Backend header）

crowd-frontend 顶部"数据库后端"选择器（HBase / MySQL / Neo4j / Mongo）→ axios 拦截器给每个请求加 header `X-DB-Backend: <选择>` → nginx-strategy 按 `$http_x_db_backend` 路由到对应 `crowd-api-<backend>-svc`。

nginx 路由映射表（核心逻辑）：

| `X-DB-Backend` header | nginx upstream |
|----------------------|---------------|
| `hbase`（或默认） | `crowd-api-hbase-svc:8081` |
| `mysql` | `crowd-api-mysql-svc:8081` |
| `neo4j` | `crowd-api-neo4j-svc:8081` |
| `mongo` | `crowd-api-mongo-svc:8081` |

```nginx
# nginx-strategy 简化示意
map $http_x_db_backend $crowd_upstream {
    default crowd-api-hbase-svc:8081;
    hbase   crowd-api-hbase-svc:8081;
    mysql   crowd-api-mysql-svc:8081;
    neo4j   crowd-api-neo4j-svc:8081;
    mongo   crowd-api-mongo-svc:8081;
}

server {
    location /api/ {
        proxy_pass http://$crowd_upstream;
        proxy_set_header Host $host;
        proxy_set_header X-DB-Backend $http_x_db_backend;
    }
}
```

手动测试切换：

```bash
# 通过 nginx 网关访问，带 header 切换后端
curl -H "X-DB-Backend: hbase"  https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets
curl -H "X-DB-Backend: mysql"  https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets
curl -H "X-DB-Backend: neo4j"  https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets
curl -H "X-DB-Backend: mongo"  https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets
```

---

## 4. 学生独立 ns 中间件连接串

学生层（namespace `db-course-<sso>`）仅部署**学生私有**的 MongoDB 与 Neo4j，用于学生自己的数据库实验与作业。连接方式取决于**调用方所在位置**：

- **学生 Pod**（同 ns 内）→ 用**短名**（`mongodb-svc:27017`）。
- **Spark/Flink on YARN**（driver 在公用 YARN，不在学生 ns）或**公用层 crowd-api 实例**（如要把 `crowd-api-neo4j` 指向学生私有 Neo4j）→ **必须用 FQDN**（`mongodb-svc.db-course-<sso>.svc.sspu.local:27017`）。

| 服务 | 学生 Pod（同 ns 短名） | Spark/Flink 或公用层 crowd-api（FQDN） | 完整连接示例（FQDN） |
|------|------------------------|------------------------------------------|----------------------|
| MongoDB（学生私有） | `mongodb-svc:27017` | `mongodb-svc.db-course-<sso>.svc.sspu.local:27017` | `mongodb://mongodb-svc.db-course-<sso>.svc.sspu.local:27017` |
| Neo4j（学生私有，Bolt） | `neo4j-svc:7687` | `neo4j-svc.db-course-<sso>.svc.sspu.local:7687` | `bolt://neo4j-svc.db-course-<sso>.svc.sspu.local:7687` |
| Neo4j（学生私有，HTTP） | `neo4j-svc:7474` | `neo4j-svc.db-course-<sso>.svc.sspu.local:7474` | `http://neo4j-svc.db-course-<sso>.svc.sspu.local:7474` |

---

## 5. 命名派生总表

学生 sso（如 `t01`）派生出全部租户资源名：

| 资源 | 派生规则 | 示例（sso=`t01`） |
|------|----------|------------------|
| Namespace（学生私有 ns） | `db-course-<sso>` | `db-course-t01` |
| HDFS 根（公用 HDFS 内） | `/db-course/<sso>/` | `/db-course/t01/` |
| 公用 MySQL 库（dining） | `db_course_dining_<sso>` | `db_course_dining_t01` |
| 公用 MySQL 库（crowd） | `db_course_crowd_<sso>` | `db_course_crowd_t01` |
| Kafka topic（公用 Kafka） | `track-raw-<sso>` | `track-raw-t01` |
| HBase 标签表（公用 HBase） | `crowd:<sso>_tag` | `crowd:t01_tag` |
| HBase 人群包表（公用 HBase） | `crowd:<sso>_packet` | `crowd:t01_packet` |
| 学生私有 MongoDB | `mongodb-svc.db-course-<sso>.svc.sspu.local:27017` | `mongodb-svc.db-course-t01.svc.sspu.local:27017` |
| 学生私有 Neo4j | `neo4j-svc.db-course-<sso>.svc.sspu.local:7687`（默认 db `neo4j`） | `neo4j-svc.db-course-t01.svc.sspu.local:7687` |
| DolphinScheduler project | `db-course-<sso>` | `db-course-t01` |

---

## 6. spark-submit 完整模板

提交到公用 YARN，连接公用 hdfs/hbase/kafka/mysql（按 sso 隔离库名/目录）。把 `<sso>` 替换为学生 sso（如 `t01`），`<yourpkg>`/`<YourJob>`/`<your>-spark.jar` 替换为实际值：

```bash
spark-submit --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032 \
  --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000 \
  --conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local \
  --conf spark.hadoop.zookeeper.znode.parent=/hbase \
  --conf spark.sql.warehouse.dir=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<sso>/hive-warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --class com.<yourpkg>.<YourJob> \
  hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<sso>/jars/<your>-spark.jar \
  --dt $(date +%Y%m%d) \
  --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_<sso>?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<sso>
```

> **注意**：spark driver 在公用 YARN，连**学生 ns 私有** MongoDB / Neo4j 必须用 FQDN（见 §4）；连公用 MySQL/HBase/Kafka 也用 FQDN。

---

## 7. flink-run 完整模板

提交到公用 YARN（`-m yarn-cluster`），jar 必须先放到 HDFS（`/db-course/<sso>/jars/`）：

```bash
export HADOOP_CONF_DIR=/opt
flink run -m yarn-cluster -d -p 4 -yjm 1024 -ytm 2048 -yqu root.default \
  -c com.<yourpkg>.<YourFlinkJob> \
  /db-course/<sso>/jars/<your>-flink.jar \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<sso> \
  --output-path hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<sso>/warehouse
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
