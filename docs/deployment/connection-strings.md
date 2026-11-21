# 中间件连接串清单

> 全公用架构：所有中间件部署一套。HDFS/HBase/MySQL crowd/Hive/Redis 靠 **`<id>`** 命名隔离（目录/表名/库名/key）；**Kafka、MongoDB、Neo4j 是共享的**。**关键规则**：Spark/Flink driver 运行在公用 YARN，连接任何服务**必须用 FQDN**。

---

## 1. 每个学生的资源清单（核心 — 全公用 + `<id>` 隔离）

所有中间件只部署一套（公用层 `bigdata-infra-mxk`），没有学生 namespace。学生身份 = 前端输入的 `<id>`（如 `student01`）。HDFS/HBase/MySQL crowd/Hive/Redis 靠命名规则隔离；**Kafka、MongoDB、Neo4j 是共享的，没有 per-student 隔离**：

| 组件 | 实例 | 按 `<id>` 隔离方式 | 例（id=`student01`） |
|------|------|-------------------|---------------|
| HDFS | 公用集群 | 目录前缀 | `/db-course/student01/` |
| YARN | 公用集群 | —（提交作业带 `--student-id`） | — |
| Kafka | 公用集群 | **共享 topic + 消费组隔离** | `track-raw` / `track-clean`，消费组 `flink-track-etl-student01` |
| HBase | 公用集群 | 表前缀（namespace `default`） | `default:student01_tag` / `default:student01_packet` |
| MySQL | 公用实例 | dining 共享；crowd 按库名 | `db_course_dining`（共享）/ `db_course_crowd_student01` |
| Redis | 公用实例 | key 前缀 | `track:counter:total:student01:20260626` |
| MongoDB | 公用实例 | **共享 db** | `db_course_crowd`（广告创意集合，当前无 per-student 隔离） |
| Neo4j | 公用实例（Community 单 db） | **无 per-student 隔离** | 公用 `:User{user_id}`；没有 `student_id` 属性 |
| Hive | 公用实例 | 库名 + HDFS 目录 | `student01_ods` / `student01_dwd` / `student01_dws` / `student01_ads`；表数据在 `/user/hive/warehouse/student01_*.db` |
| Hive metastore | 公用实例 | 共享 | 所有学生共用一个 metastore 服务；库名按 `<id>` 区分，metastore 本身不按学生拆 |
| crowd-api（单一实例，应用层选后端） | 公用 | — | `crowd-api-svc:8081`（三维 × 后端标识见 §3） |
| dining-api / 前端 | 公用 | — | — |
| DolphinScheduler | 公用 | project 名 | `db-course-student01` |
| Flink 作业 | 提交公用 YARN | consumer group | `flink-track-etl-student01` |
| Spark 作业 | 提交公用 YARN | —（作业内按 `<id>` 读写上述资源） | — |

**关键含义**：**没有学生 ns**。Onboarding 不再部署中间件，只创建"逻辑命名资源"（MySQL 库、HBase 表、Kafka topic、HDFS 目录、Hive 库、DS project）。

---

## 2. 公用层连接串（FQDN，全租户共享） {#2-fqdn}

公用层部署在命名空间 `bigdata-infra-mxk`，全集群共享。集群 DNS 后缀为 **`sspu.local`**（FQDN 形式 `<svc>.<ns>.svc.sspu.local`）。

| 组件 | 地址 | 连接示例 |
|------|------|----------|
| HDFS NameNode | `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000` | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/` |
| YARN ResourceManager | `10.100.1.114:8032` | `spark-submit --master yarn --deploy-mode cluster --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032` |
| Kafka bootstrap | `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` | `--bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` |
| HBase ZooKeeper quorum | `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181` | `--conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local` |
| HBase znode parent | `/hbase` | `--conf spark.hadoop.zookeeper.znode.parent=/hbase` |
| DolphinScheduler API | `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler` | `DS_URL` 环境变量；UI 浏览器访问同地址 |
| 公用 MySQL | `mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306` | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining?useSSL=false&serverTimezone=Asia/Shanghai` |
| 公用 Redis | `redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` | `redis://redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` |
| 公用 MongoDB | `mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017` | `mongodb://mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017/db_course_crowd` |
| 公用 Neo4j（Bolt） | `neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687` | `bolt://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687` |
| 公用 Neo4j（HTTP） | `neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7474` | `http://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7474` |
| 共享后端 dining-api | `dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` | `http://dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080` |

---

## 3. crowd-api 单一实例 + 三维后端（公用层）

公用层只部署 **一个 crowd-api 实例**（Helm 部署，所有 `@StorageBackend` 实现同时装载，不再用 Spring `@Profile` 分多副本）。**后端选择下沉到应用层**——`StorageBenchmarkInterceptor` 拦截器按 crowd / graph / ad **三个维度**各自独立解析要用的存储后端。nginx 只做转发，不再按 header 路由到不同 Service。

每个维度可选的后端标识（仍是历史名词，便于理解）：

| 维度 | 可选后端标识 | 对应 service 实现（`@StorageBackend(...)`） |
|------|-------------|------------------------------------------|
| crowd（人群包查询） | `hbase` / `mysql` | `CrowdQueryServiceHBaseImpl` / `CrowdQueryServiceMysqlImpl` |
| graph（关系图查询） | `neo4j` / `mysql-graph` | `GraphQueryServiceNeo4jImpl` / `GraphQueryServiceMysqlImpl` |
| ad（广告创意读取） | `mongo` / `mysql-json` | `AdCreativeReadServiceMongoImpl` / `AdCreativeReadServiceMysqlImpl` |

> **关键**：`neo4j` 不是 crowd 维度的后端，而是 graph 维度；`mongo` 是 ad 维度。三个维度互不耦合，可以在一次请求里同时用 `X-Crowd-Backend: hbase` + `X-Graph-Backend: mysql-graph` + `X-Ad-Backend: mongo`。
>
> 另外两个 header 不属于这三维：dining-api 的缓存维度用 `X-Dining-Cache: redis | none`（点餐前端四维选择器的第 4 维）；定向广告全链路用 `X-Targeting-Backend: polyglot | mysql`（见 [定向广告](../architecture/targeted-ad.md)）。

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

crowd-frontend 顶部选择器调 `POST /api/admin/storage-default` 修改**学生默认**（带 `X-Student-Id`）；dining-frontend 顶栏调 `POST /api/v1/admin/storage-default` 修改**公共默认**。后续请求不显式带 header 即走对应默认值。

> **前端入口（带截图）**：点餐前端「选择本次后端」框（本次会话具体值 header）、点餐前端顶栏「默认后端」（公共默认，控制数据生成器等无 header 流量）、广告平台顶栏「数据库后端对比」（按学生默认，控制压测目标）、广告平台「压测控制」页（留空学生 ID = 压测老师的无前缀表）。详见 [前端后端切换 UI](../architecture/frontend-backend-switch.md)。

```bash
# 通过 nginx 网关访问，用显式 header 切换三个维度
curl -H "X-Student-Id: student01" -H "X-Crowd-Backend: hbase" \
  "http://test3.bbt.sspu.edu.cn/api/crowd/list"
curl -H "X-Student-Id: student01" -H "X-Crowd-Backend: mysql" \
  "http://test3.bbt.sspu.edu.cn/api/crowd/list"

# 图扩展是 POST + JSON body，不是 GET query
curl -X POST -H "Content-Type: application/json" \
  -H "X-Student-Id: student01" -H "X-Graph-Backend: neo4j" \
  -d '{"seed_crowd_id":"crowd_x","expand_depth":2,"expand_type":"co_visit","limit":100}' \
  "http://test3.bbt.sspu.edu.cn/api/crowd/graph/expand"
curl -X POST -H "Content-Type: application/json" \
  -H "X-Student-Id: student01" -H "X-Graph-Backend: mysql-graph" \
  -d '{"seed_crowd_id":"crowd_x","expand_depth":2,"expand_type":"co_visit","limit":100}' \
  "http://test3.bbt.sspu.edu.cn/api/crowd/graph/expand"

# 广告创意是路径参数 /api/ad/creative/{adId}
curl -H "X-Student-Id: student01" -H "X-Ad-Backend: mongo" \
  "http://test3.bbt.sspu.edu.cn/api/ad/creative/c01"
curl -H "X-Student-Id: student01" -H "X-Ad-Backend: mysql-json" \
  "http://test3.bbt.sspu.edu.cn/api/ad/creative/c01"

# 看响应头里的实际后端 + 延迟
curl -s -D - -o /dev/null -H "X-Student-Id: student01" -H "X-Crowd-Backend: mysql" \
  "http://test3.bbt.sspu.edu.cn/api/crowd/list" | grep -iE "x-backend|x-latency-ms"

# 改该学生的默认后端（crowd-api；前端选择器内部就是打这个接口）
curl -X POST -H "Content-Type: application/json" -H "X-Student-Id: student01" \
  "http://test3.bbt.sspu.edu.cn/api/admin/storage-default" \
  -d '{"crowd":"mysql","graph":"mysql-graph","ad":"mysql-json"}'
```

### 4.2 全局 ID 机制

学生身份 = 前端输入的 **`<id>`**（紧邻数据库后端选择器的输入框），不是 SSO/登录。整个数据隔离链路：

```
① 前端"我的 ID"输入框 → localStorage 持久化
② axios 拦截器给每个请求加 header: X-Student-Id: <id>
③ 后端校验格式 ^[a-z0-9_-]{1,64}$（防注入），然后拼表名/库名/key
④ Spark/Flink 作业带 --student-id <id> 参数，读写按 <id> 隔离的资源
⑤ DolphinScheduler workflow 按 <id> 参数化所有 topic/mysql/hbase/flink group/hive 库
```

**校验规则**：`<id>` 必须匹配 `^[a-z0-9_-]{1,64}$`，长度 1–64 字符。非法 ID → 400 Bad Request。

---

## 5. 我的连接串速查

填入你的 `<id>`（如 `student01`），即可得到所有组件的连接串：

| 组件 | 连接串模板 | 例（id=`student01`） |
|------|-----------|---------------|
| HDFS 根目录 | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/` | `hdfs://.../db-course/student01/` |
| Hive 库 | `<id>_ods` / `<id>_dwd` / `<id>_dws` / `<id>_ads` | `student01_ods` / `student01_dwd` / `student01_dws` / `student01_ads` |
| MySQL dining | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining`（共享） | `jdbc:mysql://.../db_course_dining` |
| MySQL crowd | `jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_crowd_<id>` | `jdbc:mysql://.../db_course_crowd_student01` |
| Kafka topic（raw） | `track-raw`（共享） | `track-raw` |
| Kafka topic（clean） | `track-clean`（共享） | `track-clean` |
| HBase tag 表 | `default:<id>_tag` | `default:student01_tag` |
| HBase packet 表 | `default:<id>_packet` | `default:student01_packet` |
| Redis key 前缀 | `track:counter:total:<id>:<dt>` | `track:counter:total:student01:20260626` |
| MongoDB db | `db_course_crowd`（共享） | `db_course_crowd` |
| Neo4j | 公用 `:User{user_id}`，无 per-student 隔离 | `:User` |
| DolphinScheduler project | `db-course-<id>` | `db-course-student01` |
| Flink consumer group | `flink-track-etl-<id>` | `flink-track-etl-student01` |
| Spark `--student-id` | `--student-id <id>` | `--student-id student01` |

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
  --conf spark.sql.warehouse.dir=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/user/hive/warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --class com.<yourpkg>.<YourJob> \
  hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/jars/<your>-spark.jar \
  --dt $(date +%Y%m%d) \
  --student-id <id> \
  --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw
```

> **注意**：spark driver 在公用 YARN，连所有服务都必须用 FQDN。`--student-id <id>` 用于 Spark 作业内拼 HBase 表名（`default:<id>_packet`）、Hive 库名等；Kafka topic 是共享的 `track-raw`，不拼 `<id>`。
>
> `--mysql-url` 要按 job 选库：`KafkaToOdsJob` / `MySQLToOdsJob` 用共享 `db_course_dining`；`CrowdComputeJob` / `ALSRecJob` 用 `db_course_crowd_<id>`。上面的模板只示例了 dining 库。

---

## 7. flink-run 完整模板

提交到公用 YARN（`-m yarn-cluster`），jar 必须先放到 HDFS（`/db-course/<id>/jars/`）：

```bash
export HADOOP_CONF_DIR=/opt
flink run -m yarn-cluster -d -p 16 -yjm 1024 -ytm 2048 -yqu root.default \
  -c com.<yourpkg>.<YourFlinkJob> \
  /db-course/<id>/jars/<your>-flink.jar \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw \
  --sink-topic track-clean \
  --output-path hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/<id>/warehouse/ods/track_event \
  --start-position group-offsets \
  --group-id flink-track-etl-<id> \
  --student-id <id> \
  --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root
```

参数说明：

- `-m yarn-cluster`：提交到公用 YARN，driver/AM 在 YARN 上启动。
- `-d`：detached 模式，提交后立即返回。
- `-p 16`：并行度 16，与共享 `track-raw` 的 16 分区对齐（orchestrate 的 Flink REST 提交也传 `parallelism: 16`）。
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

- `deploy/helm/onboard-student.sh <id>`：在公用 ns `bigdata-infra-mxk` 的中间件 Pod 里创建一套**按学生命名**的资源——MySQL 库 `db_course_{dining,crowd}_<id>` / HBase 表 `crowd:<id>_{tag,packet}` / Kafka topic `track-{raw,clean}-<id>` / HDFS 目录 `/db-course/<id>/` / MongoDB db `db_<id>`。**注意：这套资源与 orchestrate 实际使用的资源并不完全一致**：实际作业读共享 `db_course_dining` / 共享 `track-raw` / `default:<id>_*` / 共享 `db_course_crowd`，大部分 onboarding 资源目前是空置的。以 `scripts/dolphinscheduler-orchestrate.py` 的 getter 为准。
- `scripts/ds-onboard-student.py <id>`：创建 DS 用户 `student-<id>` + project `db-course-<id>`，再调 `scripts/dolphinscheduler-orchestrate.py --student-id <id>` 生成并部署参数化 workflow（HBase/MySQL/Hive/HDFS/消费组按 `<id>` 拼接；Kafka topic 是共享的）。
- Hive 库 `<id>_{ods,dws,ads}` 由 `init-hive-tables` 工作流创建；**`<id>_dwd` 目前不会自动创建**，跑实验 5 前需手工建。
- Neo4j 是公用实例，**没有** `student_id` 属性隔离；MongoDB 也是共享 `db_course_crowd`。

> **关键**：onboarding **不创建 namespace、不部署任何中间件**，全部在公用实例里按命名规则隔离；但“命名资源”与“实际作业使用的资源”存在上述差异。

workflow 内参数化替换对照：

| 参数 | 模板值 | 例（id=`student01`） |
|------|--------|---------------|
| Kafka topic | `track-raw` / `track-clean`（共享） | `track-raw` / `track-clean` |
| MySQL dining | `db_course_dining`（共享） | `db_course_dining` |
| MySQL crowd | `db_course_crowd_<id>` | `db_course_crowd_student01` |
| HBase table | `default:<id>_packet` / `default:<id>_tag` | `default:student01_packet` / `default:student01_tag` |
| Flink group | `flink-track-etl-<id>` | `flink-track-etl-student01` |
| Hive 库 | `<id>_ods` / `<id>_dwd` / `<id>_dws` / `<id>_ads` | `student01_ods` / `student01_dwd` / `student01_dws` / `student01_ads` |
| Spark `--student-id` | `<id>` | `student01` |
| HDFS jar 路径 | `/db-course/<id>/jars/` | `/db-course/student01/jars/` |
