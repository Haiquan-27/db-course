# 中间件连接串清单

> 全公用架构：所有中间件部署一套，学生靠 **`<id>`** 隔离（库名/表名/topic/目录/key/label）。**关键规则**：Spark/Flink driver 运行在公用 YARN，连接任何服务**必须用 FQDN**。

---

## 1. 每个学生的资源清单（核心 — 全公用 + `<id>` 隔离）

所有中间件只部署一套（公用层 `bigdata-infra-mxk`），没有学生 namespace。学生身份 = 前端输入的 `<id>`（如 `t01`），所有数据靠命名规则隔离：

| 组件 | 实例 | 按 `<id>` 隔离方式 | 例（id=`t01`） |
|------|------|-------------------|---------------|
| HDFS | 公用集群 | 目录前缀 | `/db-course/t01/` |
| YARN | 公用集群 | —（提交作业带 `--student-id`） | — |
| Kafka | 公用集群 | topic | `track-raw-t01` / `track-clean-t01` |
| HBase | 公用集群 | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| MySQL | 公用实例 | 库名 | `db_course_dining_t01` / `db_course_crowd_t01` |
| Redis | 公用实例 | key 前缀 | `track:counter:total:t01:20260626` |
| MongoDB | 公用实例 | 独立 db | `db_t01`（广告创意集合） |
| Neo4j | 公用实例（Community 单 db） | 节点 label / `student_id` 属性 | `:User_t01` 或 `WHERE n.student_id='t01'` |
| Hive | 公用实例 | 库名 + HDFS 目录 | `t01_ods` / `t01_dws` / `t01_ads` 或 `/db-course/t01/warehouse` |
| Hive metastore | 公用实例 | 库名 | `hive_metastore_t01` |
| crowd-api（4 后端实例） | 公用 | — | `crowd-api-{hbase,mysql,mysql-graph,mysql-json}-svc`（neo4j/mongo 走 hbase 实例） |
| dining-api / 前端 | 公用 | — | — |
| DolphinScheduler | 公用 | project 名 | `db-course-t01` |
| Flink 作业 | 提交公用 YARN | consumer group | `flink-track-etl-t01` |
| Spark 作业 | 提交公用 YARN | —（作业内按 `<id>` 读写上述资源） | — |

**关键含义**：**没有学生 ns**。Onboarding 不再部署中间件，只创建"逻辑命名资源"（MySQL 库、HBase 表、Kafka topic、HDFS 目录、Hive 库、DS project）。

---

## 2. 公用层连接串（FQDN，全租户共享） {#2-fqdn}

公用层部署在命名空间 `bigdata-infra-mxk`，全集群共享。集群 DNS 后缀为 `ssp.local`（FQDN 形式 `<svc>.<ns>.svc.sspu.local`）。

| 组件 | 地址 | 连接示例 |
|------|------|----------|
| HDFS NameNode | `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000` | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/` |
| YARN ResourceManager | `10.100.1.114:8032` | `spark-submit --master yarn --deploy-mode cluster --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032` |
| Kafka bootstrap | `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` | `--bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` |
| HBase ZooKeeper quorum | `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181` | `--conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local` |
| HBase znode parent | `/hbase` | `--conf spark.hadoop.zookeeper.znode.parent=/hbase` |
| DolphinScheduler API | `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler` | `DS_URL` 环境变量；UI 浏览器访问同地址 |
| 公用 MySQL | `mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306` | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_<id>?useSSL=false&serverTimezone=Asia/Shanghai` |
| 公用 Redis | `redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` | `redis://redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` |
| 公用 MongoDB | `mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017` | `mongodb://mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017/db_<id>` |
| 公用 Neo4j（Bolt） | `neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687` | `bolt://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687` |
| 公用 Neo4j（HTTP） | `neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7474` | `http://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7474` |
| 共享后端 dining-api | `dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` | `http://dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` |

---

## 3. 多 crowd-api 数据库后端实例（公用层）

公用层部署 **4 个 crowd-api 实例**，每个激活一组 Spring `@Profile`，对应一种数据库后端。前端通过 `X-DB-Backend` header 由 nginx 路由（见 §4）。**注意**：`neo4j` / `mongo` 不是独立实例——这两个二级 profile 随 `crowd-api-hbase` 实例一同激活，nginx 把 `neo4j` / `mongo` header 也路由到 `crowd-api-hbase-svc`（该实例同时装载 `neo4j` / `mongo` profile，按 header 在运行期选用对应 service 实现）。

| 数据库后端 | crowd-api 实例 | Spring Profile | Service（公用 ns 内短名） | Service 跨 ns FQDN |
|-----------|---------------|---------------|--------------------------|---------------------|
| HBase | `crowd-api-hbase` | `hbase` | `crowd-api-hbase-svc:8081` | `crowd-api-hbase-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| MySQL | `crowd-api-mysql` | `mysql` | `crowd-api-mysql-svc:8081` | `crowd-api-mysql-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| MySQL graph | `crowd-api-mysql-graph` | `mysql-graph` | `crowd-api-mysql-graph-svc:8081` | `crowd-api-mysql-graph-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| MySQL json | `crowd-api-mysql-json` | `mysql-json` | `crowd-api-mysql-json-svc:8081` | `crowd-api-mysql-json-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| Neo4j（二级 profile） | 走 `crowd-api-hbase` 实例 | `hbase,neo4j` | `crowd-api-hbase-svc:8081` | `crowd-api-hbase-svc.bigdata-infra-mxk.svc.sspu.local:8081` |
| Mongo（二级 profile） | 走 `crowd-api-hbase` 实例 | `hbase,mongo` | `crowd-api-hbase-svc:8081` | `crowd-api-hbase-svc.bigdata-infra-mxk.svc.sspu.local:8081` |

健康检查：

```bash
# 在公用 ns Pod 内
curl http://crowd-api-hbase-svc:8081/actuator/health
curl http://crowd-api-mysql-svc:8081/actuator/health
curl http://crowd-api-mysql-graph-svc:8081/actuator/health
curl http://crowd-api-mysql-json-svc:8081/actuator/health
```

---

## 4. 前端数据库后端切换（X-DB-Backend header）+ 全局 ID 机制 {#4-x-db-backend-header-id}

### 4.1 数据库后端切换

crowd-frontend 顶部"数据库后端"选择器（HBase / MySQL / Neo4j / Mongo）→ axios 拦截器给每个请求加 header `X-DB-Backend: <选择>` → nginx-strategy 按 `$http_x_db_backend` 路由到对应 crowd-api 实例。**注意**：`neo4j` / `mongo` 这两个 header 也路由到 `crowd-api-hbase-svc`（该实例同时装载 `neo4j` / `mongo` 二级 profile，按 header 在运行期选用对应 service 实现），不存在独立的 `crowd-api-neo4j` / `crowd-api-mongo` Service。

nginx 路由映射表（核心逻辑）：

| `X-DB-Backend` header | nginx upstream |
|----------------------|---------------|
| `hbase`（或默认） | `crowd-api-hbase-svc:8081` |
| `mysql` | `crowd-api-mysql-svc:8081` |
| `mysql-graph` | `crowd-api-mysql-graph-svc:8081` |
| `mysql-json` | `crowd-api-mysql-json-svc:8081` |
| `neo4j` | `crowd-api-hbase-svc:8081`（走 hbase 实例的 neo4j profile） |
| `mongo` | `crowd-api-hbase-svc:8081`（走 hbase 实例的 mongo profile） |

```nginx
# nginx-strategy 简化示意
map $http_x_db_backend $crowd_upstream {
    default       crowd-api-hbase-svc:8081;
    hbase         crowd-api-hbase-svc:8081;
    mysql         crowd-api-mysql-svc:8081;
    mysql-graph   crowd-api-mysql-graph-svc:8081;
    mysql-json    crowd-api-mysql-json-svc:8081;
    neo4j         crowd-api-hbase-svc:8081;   # 二级 profile，走 hbase 实例
    mongo         crowd-api-hbase-svc:8081;   # 二级 profile，走 hbase 实例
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
curl -H "X-DB-Backend: hbase"       https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mysql"       https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mysql-graph" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mysql-json"  https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: neo4j"       https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mongo"       https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
```

### 4.2 全局 ID 机制

学生身份 = 前端输入的 **`<id>`**（紧邻数据库后端选择器的输入框），不是 SSO/登录。整个数据隔离链路：

```
① 前端"我的 ID"输入框 → localStorage 持久化
② axios 拦截器给每个请求加 header: X-Student-Id: <id>
③ 后端校验格式 ^[a-z0-9_-]+$（防注入），然后拼表名/库名/key
④ Spark/Flink 作业带 --student-id <id> 参数，读写按 <id> 隔离的资源
⑤ DolphinScheduler workflow 按 <id> 参数化所有 topic/mysql/hbase/flink group/hive 库
```

**校验规则**：`<id>` 必须匹配 `^[a-z0-9_-]+$`，长度 2-32 字符。非法 ID → 400 Bad Request。

---

## 5. 我的连接串速查

填入你的 `<id>`（如 `t01`），即可得到所有组件的连接串：

| 组件 | 连接串模板 | 例（id=`t01`） |
|------|-----------|---------------|
| HDFS 根目录 | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/` | `hdfs://.../db-course/t01/` |
| Hive 库 | `<id>_ods` / `<id>_dws` / `<id>_ads` | `t01_ods` / `t01_dws` / `t01_ads` |
| MySQL dining | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_<id>` | `jdbc:mysql://.../db_course_dining_t01` |
| MySQL crowd | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_crowd_<id>` | `jdbc:mysql://.../db_course_crowd_t01` |
| Kafka topic（raw） | `track-raw-<id>` | `track-raw-t01` |
| Kafka topic（clean） | `track-clean-<id>` | `track-clean-t01` |
| HBase tag 表 | `crowd:<id>_tag` | `crowd:t01_tag` |
| HBase packet 表 | `crowd:<id>_packet` | `crowd:t01_packet` |
| Redis key 前缀 | `track:counter:total:<id>:<dt>` | `track:counter:total:t01:20260626` |
| MongoDB db | `db_<id>` | `db_t01` |
| Neo4j label | `:User_<id>` 或 `WHERE n.student_id='<id>'` | `:User_t01` |
| DolphinScheduler project | `db-course-<id>` | `db-course-t01` |
| Flink consumer group | `flink-track-etl-<id>` | `flink-track-etl-t01` |
| Spark `--student-id` | `--student-id <id>` | `--student-id t01` |

---

## 6. spark-submit 完整模板 {#6-spark-submit}

提交到公用 YARN，连接公用 hdfs/hbase/kafka/mysql（按 `<id>` 隔离库名/目录）。把 `<id>` 替换为你的学生 ID（如 `t01`），`<yourpkg>`/`<YourJob>`/`<your>-spark.jar` 替换为实际值：

```bash
spark-submit --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032 \
  --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000 \
  --conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local \
  --conf spark.hadoop.zookeeper.znode.parent=/hbase \
  --conf spark.sql.warehouse.dir=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/hive-warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --class com.<yourpkg>.<YourJob> \
  hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/jars/<your>-spark.jar \
  --dt $(date +%Y%m%d) \
  --student-id <id> \
  --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_<id>?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<id>
```

> **注意**：spark driver 在公用 YARN，连所有服务都必须用 FQDN。`--student-id <id>` 用于 Spark 作业内拼 HBase 表名（`crowd:<id>_packet`）、MySQL 库名等。

---

## 7. flink-run 完整模板

提交到公用 YARN（`-m yarn-cluster`），jar 必须先放到 HDFS（`/db-course/<id>/jars/`）：

```bash
export HADOOP_CONF_DIR=/opt
flink run -m yarn-cluster -d -p 4 -yjm 1024 -ytm 2048 -yqu root.default \
  -c com.<yourpkg>.<YourFlinkJob> \
  /db-course/<id>/jars/<your>-flink.jar \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<id> \
  --sink-topic track-clean-<id> \
  --output-path hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/warehouse/ods/track_event \
  --start-position group-offsets \
  --group-id flink-track-etl-<id> \
  --student-id <id> \
  --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_crowd_<id>?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root
```

参数说明：

- `-m yarn-cluster`：提交到公用 YARN，driver/AM 在 YARN 上启动。
- `-d`：detached 模式，提交后立即返回。
- `-p 4`：并行度 4。
- `-yjm 1024 -ytm 2048`：JobManager 1024MB / TaskManager 2048MB。
- `-yqu root.default`：YARN 队列。
- `--group-id flink-track-etl-<id>`：**每学生独立消费组**，互不干扰。
- `--student-id <id>`：Redis key 前缀（`track:counter:total:<id>:<dt>`）。
- `HADOOP_CONF_DIR`：容器内 Hadoop 配置目录（提供 `core-site.xml`/`hdfs-site.xml`/`yarn-site.xml`）。

> **关键**：`--group-id` 必须带 `<id>`，否则两个学生的 Flink 作业会共用消费组，导致 Kafka 消费错乱。

---

## 8. DolphinScheduler：作业统一调度入口

**学生所有 Spark/Flink 作业必须通过 DolphinScheduler 调度，不在本地直跑。** DS workflow 按 `<id>` 参数化所有资源名，确保隔离。

Onboarding 由两条脚本协作完成（`bash deploy/helm/onboard-student.sh <id>` 一键调用）：

- `deploy/helm/onboard-student.sh <id>`：在公用 ns `bigdata-infra-mxk` 的中间件 Pod 里创建命名资源——MySQL 库 `db_course_{dining,crowd}_<id>` / HBase 表 `crowd:<id>_{tag,packet}` / Kafka topic `track-{raw,clean}-<id>` / HDFS 目录 `/db-course/<id>/` / MongoDB db `db_<id>`。Neo4j 靠 `student_id` 属性隔离（Community 单 db，无需建库）；Hive 库 `<id>_{ods,dws,ads}` 由 Spark 作业首次运行时自动建。
- `scripts/ds-onboard-student.py <id>`：创建 DS 用户 `student-<id>` + project `db-course-<id>`，再调 `scripts/dolphinscheduler-orchestrate.py --student-id <id>` 生成并部署参数化 workflow（topic/mysql/hbase/flink group/hive 库/jar 路径全部按 `<id>` 拼接）。

> **关键**：onboarding **不创建 namespace、不部署任何中间件**，全部在公用实例里按命名规则隔离。

workflow 内参数化替换对照：

| 参数 | 模板值 | 例（id=`t01`） |
|------|--------|---------------|
| Kafka topic | `track-raw-<id>` | `track-raw-t01` |
| MySQL dining | `db_course_dining_<id>` | `db_course_dining_t01` |
| MySQL crowd | `db_course_crowd_<id>` | `db_course_crowd_t01` |
| HBase table | `crowd:<id>_packet` / `crowd:<id>_tag` | `crowd:t01_packet` / `crowd:t01_tag` |
| Flink group | `flink-track-etl-<id>` | `flink-track-etl-t01` |
| Hive 库 | `<id>_ods` / `<id>_dws` / `<id>_ads` | `t01_ods` / `t01_dws` / `t01_ads` |
| Spark `--student-id` | `<id>` | `t01` |
| HDFS jar 路径 | `/db-course/<id>/jars/` | `/db-course/t01/jars/` |
