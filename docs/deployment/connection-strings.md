# 中间件连接串清单

> 全公用架构：所有中间件部署一套，学生靠 **`<id>`** 隔离（库名/表名/topic/目录/key/label）。**关键规则**：Spark/Flink driver 运行在公用 YARN，连接任何服务**必须用 FQDN**。

---

## 1. 每个学生的资源清单（核心 — 全公用 + `<id>` 隔离）

所有中间件只部署一套（公用层 `bigdata-infra-mxk`），没有学生 namespace。学生身份 = 前端输入的 `<id>`（如 `student01`），所有数据靠命名规则隔离：

| 组件 | 实例 | 按 `<id>` 隔离方式 | 例（id=`student01`） |
|------|------|-------------------|---------------|
| HDFS | 公用集群 | 目录前缀 | `/db-course/student01/` |
| YARN | 公用集群 | —（提交作业带 `--student-id`） | — |
| Kafka | 公用集群 | topic | `track-raw` / `track-clean` |
| HBase | 公用集群 | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| MySQL | 公用实例 | 库名 | `db_course_dining_student01` / `db_course_crowd_student01` |
| Redis | 公用实例 | key 前缀 | `track:counter:total:t01:20260626` |
| MongoDB | 公用实例 | 独立 db | `db_student01`（广告创意集合） |
| Neo4j | 公用实例（Community 单 db） | 节点 label / `student_id` 属性 | `:User_student01` 或 `WHERE n.student_id='t01'` |
| Hive | 公用实例 | 库名 + HDFS 目录 | `studenstudent01_ods` / `studenstudent01_dws` / `studenstudent01_ads` 或 `/db-course/student01/warehouse` |
| Hive metastore | 公用实例 | 库名 | `hive_metastore_student01` |
| crowd-api（单一实例，应用层选后端） | 公用 | — | `crowd-api-svc:8081`（三维 × 后端标识见 §3） |
| dining-api / 前端 | 公用 | — | — |
| DolphinScheduler | 公用 | project 名 | `db-course-student01` |
| Flink 作业 | 提交公用 YARN | consumer group | `flink-track-etl-student01` |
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
| DolphinScheduler API | `http://test1.bbt.sspu.edu.cn` | `DS_URL` 环境变量；UI 浏览器访问同地址 |
| 公用 MySQL | `mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306` | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_<id>?useSSL=false&serverTimezone=Asia/Shanghai` |
| 公用 Redis | `redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` | `redis://redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` |
| 公用 MongoDB | `mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017` | `mongodb://mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017/db_<id>` |
| 公用 Neo4j（Bolt） | `neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687` | `bolt://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687` |
| 公用 Neo4j（HTTP） | `neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7474` | `http://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7474` |
| 共享后端 dining-api | `dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` | `http://dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` |

---

## 3. crowd-api 单一实例 + 三维后端（公用层）

公用层只部署 **一个 crowd-api 实例**（helm prod，所有 `@StorageBackend` 实现同时装载，不再用 Spring `@Profile` 分多副本）。**后端选择下沉到应用层**——`StorageBenchmarkInterceptor` 拦截器按 crowd / graph / ad **三个维度**各自独立解析要用的存储后端。nginx 只做转发，不再按 header 路由到不同 Service。

每个维度可选的后端标识（仍是历史名词，便于理解）：

| 维度 | 可选后端标识 | 对应 service 实现（`@StorageBackend(...)`） |
|------|-------------|------------------------------------------|
| crowd（人群包查询） | `hbase` / `mysql` | `CrowdQueryServiceHBaseImpl` / `CrowdQueryServiceMysqlImpl` |
| graph（关系图查询） | `neo4j` / `mysql-graph` | `GraphQueryServiceNeo4jImpl` / `GraphQueryServiceMysqlImpl` |
| ad（广告创意读取） | `mongo` / `mysql-json` | `AdCreativeReadServiceMongoImpl` / `AdCreativeReadServiceMysqlImpl` |

> **关键**：`neo4j` 不是 crowd 维度的后端，而是 graph 维度；`mongo` 是 ad 维度。三个维度互不耦合，可以在一次请求里同时用 `X-Crowd-Backend: hbase` + `X-Graph-Backend: mysql-graph` + `X-Ad-Backend: mongo`。

| crowd-api 实例 | Service（公用 ns 内短名） | Service 跨 ns FQDN |
|---------------|--------------------------|---------------------|
| `crowd-api`（单一） | `crowd-api-svc:8081` | `crowd-api-svc.bigdata-infra-mxk.svc.sspu.local:8081` |

健康检查：

```bash
# 在公用 ns Pod 内（只有一个 crowd-api-svc）
curl http://crowd-api-svc:8081/actuator/health
```

---

## 4. 后端切换（X-Crowd-Backend 等 header）+ 全局 ID 机制 {#4-backend-switch}

### 4.1 后端切换机制

crowd-api 是**单一实例**，后端选择由应用层 `StorageBenchmarkInterceptor` 完成，nginx 只做转发。三个维度各有独立请求 header，每个维度按下面优先级解析：

1. **显式 header**：`X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`（取值见 §3 表）。
2. **学生默认**：带 `X-Student-Id` 时，从 `DefaultBackendService` 读该学生保存的默认后端。
3. **公共默认**：所有学生共享的兜底默认。
4. **内置兜底**：`crowd=hbase`、`graph=neo4j`、`ad=mongo`。

每个响应都带 `X-Backend`（本次实际用的后端标识，以 crowd 维度为代表）和 `X-Latency-Ms`（本次延迟，毫秒），便于观察对比。

crowd-frontend 顶部选择器调 `POST /admin/storage-default` 修改**学生默认**（带 `X-Student-Id`），后续请求不显式带 header 即走该默认值。

> **前端入口（带截图）**：点餐前端「选择本次后端」框（本次会话具体值 header）、点餐前端顶栏「默认后端」（公共默认，控制数据生成器等无 header 流量）、广告平台顶栏「数据库后端对比」（按学生默认，控制压测目标）、广告平台「压测控制」页（留空学生 ID = 压测老师的无前缀表）。详见 [前端后端切换 UI](../architecture/frontend-backend-switch.md)。

```bash
# 通过 nginx 网关访问，用显式 header 切换三个维度
curl -H "X-Student-Id: t01" -H "X-Crowd-Backend: hbase" \
  "http://test3.bbt.sspu.edu.cn/api/crowd/list"
curl -H "X-Student-Id: t01" -H "X-Crowd-Backend: mysql" \
  "http://test3.bbt.sspu.edu.cn/api/crowd/list"
curl -H "X-Student-Id: t01" -H "X-Graph-Backend: neo4j" \
  "http://test3.bbt.sspu.edu.cn/api/graph/expand?userId=u1001&depth=2"
curl -H "X-Student-Id: t01" -H "X-Graph-Backend: mysql-graph" \
  "http://test3.bbt.sspu.edu.cn/api/graph/expand?userId=u1001&depth=2"
curl -H "X-Student-Id: t01" -H "X-Ad-Backend: mongo" \
  "http://test3.bbt.sspu.edu.cn/api/ad/creative?creativeId=c01"
curl -H "X-Student-Id: t01" -H "X-Ad-Backend: mysql-json" \
  "http://test3.bbt.sspu.edu.cn/api/ad/creative?creativeId=c01"

# 看响应头里的实际后端 + 延迟
curl -s -D - -o /dev/null -H "X-Student-Id: t01" -H "X-Crowd-Backend: mysql" \
  "http://test3.bbt.sspu.edu.cn/api/crowd/list" | grep -iE "x-backend|x-latency-ms"

# 改该学生的默认后端（前端选择器内部就是打这个接口）
curl -X POST -H "Content-Type: application/json" -H "X-Student-Id: t01" \
  "http://test3.bbt.sspu.edu.cn/admin/storage-default" \
  -d '{"crowd":"mysql","graph":"mysql-graph","ad":"mysql-json"}'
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

填入你的 `<id>`（如 `student01`），即可得到所有组件的连接串：

| 组件 | 连接串模板 | 例（id=`student01`） |
|------|-----------|---------------|
| HDFS 根目录 | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/` | `hdfs://.../db-course/student01/` |
| Hive 库 | `<id>_ods` / `<id>_dws` / `<id>_ads` | `studenstudent01_ods` / `studenstudent01_dws` / `studenstudent01_ads` |
| MySQL dining | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_<id>` | `jdbc:mysql://.../db_course_dining_student01` |
| MySQL crowd | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_crowd_<id>` | `jdbc:mysql://.../db_course_crowd_student01` |
| Kafka topic（raw） | `track-raw-<id>` | `track-raw` |
| Kafka topic（clean） | `track-clean-<id>` | `track-clean` |
| HBase tag 表 | `crowd:<id>_tag` | `crowd:t01_tag` |
| HBase packet 表 | `crowd:<id>_packet` | `crowd:t01_packet` |
| Redis key 前缀 | `track:counter:total:<id>:<dt>` | `track:counter:total:t01:20260626` |
| MongoDB db | `db_<id>` | `db_student01` |
| Neo4j label | `:User_<id>` 或 `WHERE n.student_id='<id>'` | `:User_student01` |
| DolphinScheduler project | `db-course-<id>` | `db-course-student01` |
| Flink consumer group | `flink-track-etl-<id>` | `flink-track-etl-student01` |
| Spark `--student-id` | `--student-id <id>` | `--student-id t01` |

---

## 6. spark-submit 完整模板 {#6-spark-submit}

提交到公用 YARN，连接公用 hdfs/hbase/kafka/mysql（按 `<id>` 隔离库名/目录）。把 `<id>` 替换为你的学生 ID（如 `student01`），`<yourpkg>`/`<YourJob>`/`<your>-spark.jar` 替换为实际值：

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

| 参数 | 模板值 | 例（id=`student01`） |
|------|--------|---------------|
| Kafka topic | `track-raw-<id>` | `track-raw` |
| MySQL dining | `db_course_dining_<id>` | `db_course_dining_student01` |
| MySQL crowd | `db_course_crowd_<id>` | `db_course_crowd_student01` |
| HBase table | `crowd:<id>_packet` / `crowd:<id>_tag` | `crowd:t01_packet` / `crowd:t01_tag` |
| Flink group | `flink-track-etl-<id>` | `flink-track-etl-student01` |
| Hive 库 | `<id>_ods` / `<id>_dws` / `<id>_ads` | `studenstudent01_ods` / `studenstudent01_dws` / `studenstudent01_ads` |
| Spark `--student-id` | `<id>` | `t01` |
| HDFS jar 路径 | `/db-course/<id>/jars/` | `/db-course/student01/jars/` |
