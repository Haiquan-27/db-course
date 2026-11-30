# 实验 8 · 点查与查询服务

同一套数据，两种查法，代价差两三个数量级。前面七个实验把数仓从 ODS 一路搭到 ADS，
这个实验回答最后一个问题：**为什么有了 ADS 还需要一条慢路径？**

- **快路径**：与具体用户**无关**的统计（大盘、事件、漏斗、分布、排行榜、留存曲线）。
  Spark 批处理提前聚合成 `ads.*` → MySQL → Redis 缓存 ⇒ **毫秒级**。
- **慢路径**：与**单个用户**相关的查询（"这个用户这一年到底干了什么"）。
  对 Hive 里的 `dws` / `dwd` **现算** ⇒ **秒级**。

快路径之所以快，前提是"所有与具体用户无关的统计都已经提前算好了"。而 100 万个用户各自的
明细**没法预先给每个人各算一份** —— 那就是把明细拷一遍。所以这部分只能现查，慢是设计的一部分。

!!! important "两条路径的耗时差是这门课要对照的东西，不是缺陷"
    把 STS 关掉、给用户查询也建一套预聚合表，等于把要讲的东西删掉。
    `RetentionController` 刻意把两者放在同一个 controller、同一个页面标签页里，
    响应里带上 `elapsedMs`，让页面上直接显示这个数字。

本实验的对象：

- `deploy/helm/db-course/templates/app/spark-thrift.yaml` —— 慢路径的载体
- `db-course-analytics/.../service/SparkQueryService.java` —— 怎么连、怎么设护栏
- `db-course-analytics/.../controller/RetentionController.java` —— 四个端点
- `db-course-analytics/.../controller/HealthController.java` —— 三种中间件的真实探活

```mermaid
flowchart LR
    subgraph fast["快路径 · 毫秒"]
        direction TB
        A1["ads.*（Spark 批处理预聚合）"] --> A2["MySQL db_course_analytics"] --> A3["Redis 缓存"] --> A4["AdsQueryService"]
    end
    subgraph slow["慢路径 · 秒"]
        direction TB
        B1["dws.* / dwd.*（Hive on S3）"] --> B2["Spark Thrift Server<br/>:10000"] --> B3["SparkQueryService<br/>JDBC"]
    end
    A4 --> API["analytics-api :8081"]
    B3 --> API
    API --> FE["analytics-frontend<br/>/retention 页"]
```

---

## 你要做什么

1. 把 STS 打开（默认是关的），确认 pod 起来、`/api/health` 里 `spark_thrift` 变 `UP`。
2. 对同一个页面的两条接口各打一次，量出毫秒与秒的差别。
3. 读懂 `SparkQueryService.guard()` 的**四道闸门**，并亲手用 `curl` 撞一次 —— 确认
   **护栏在服务端**，前端校验挡不住 `curl`。
4. 读懂 `spark-thrift.yaml` 里几处"错了看不出来"的配置。

STS 由 Helm value 控制，默认关闭（`profiles/app.yaml` 的 `app.sparkThrift.enabled: false`）：

```bash
# 打开慢路径
helm upgrade db-course deploy/helm/db-course -n advisor-bbt \
  --reuse-values --set app.sparkThrift.enabled=true

kubectl -n advisor-bbt get pod -l app=spark-thrift -w      # 启动约 40-60 秒
kubectl -n advisor-bbt logs -l app=spark-thrift --tail=50
```

---

## `spark-thrift.yaml` 的部署形态

### 常驻 Deployment，不是按需的 Job

起一个 Spark 上下文要几十秒，而点查本身只要几秒。做成按需起 Job 的话，
**量到的就是"启动 Spark 的时间"**，那就不叫点查了。所以它是常驻 Deployment，
Service `spark-thrift-svc:10000`。

### `local[2]` 而不是 k8s 集群模式

点查的负载是"100 万行维表 + 单用户几十行明细"，单机两三秒算得完。而 k8s 模式每次会话都要
起 executor pod —— 每个 pod 还要从对象存储重拉一遍 410 MB 的 Spark 发行包（约 66 秒/pod）。
给 4 个 executor 的启动开销，换来的是把一个本来 3 秒的查询变成 90 秒。

顺带一个收获：`local` 模式没有 driver ↔ executor 的 RPC，也就不存在批处理那条
"driver 广播裸 pod 名、executor 解析不到"的坑。

### initContainer 自己拉两个 jar：缺 jar 的后果在第一次查询才暴露

`apache/spark:3.5.0` 自带 `hadoop-client-api` / `hadoop-client-runtime` 3.3.4（含 s3a 类），
但**不含** `hadoop-aws` 与 AWS SDK。少了它们，读 `s3a://` 的第一条语句就报
`No FileSystem for scheme s3a` —— 而那时 STS 已经起来、健康检查是绿的、端口在监听。

所以 `fetch-s3-jars` 这个 initContainer 在起服务之前把两个 jar 备齐，
**顺序是"先 S3、失败再回退内网 Nexus"**（两个方向都实测失败过：部分节点到不了 Nexus，
另一些节点 hadoop CLI 读 S3 正常 —— 两处都写才是幂等的）：

```bash
hadoop --config /tmp/s3cli fs -copyToLocal -f \
  s3a://db-course/jars/hadoop-aws-3.3.4.jar /opt/sparkjars/ \
  || curl -fsSkL -o /opt/sparkjars/hadoop-aws-3.3.4.jar \
     "$NEXUS/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
```

> **版本必须钉 3.3.4**（与镜像里的 `hadoop-client-api` 对齐）。3.3.6 会在写入时抛
> `NoClassDefFoundError: PrefetchingStatistics`。

### 配置只有一份 `spark-defaults.conf`，全部用 `spark.hadoop.*`

批处理那条腿就是这么传配置的，两处都用同一种形式，避免"同一份 s3a 配置有两个来源、会漂移"。
凭据留占位符 `__S3_ACCESS_KEY__` / `__S3_SECRET_KEY__`，容器启动时用 Secret 注入的环境变量
`sed` 替换到 `/tmp/spark-conf`（ConfigMap 是只读挂载）—— 直接写进 ConfigMap 的话，
任何能 `kubectl get cm` 的人都能读到密钥。

### 两个不能想当然的 key

```properties
spark.hadoop.hive.server2.thrift.bind.host=0.0.0.0
spark.hadoop.hive.server2.thrift.port=10000
```

- **为什么走 `spark.hadoop.*` 而不是 `spark.hive.*`**：`spark.hadoop.<key>` 是"把 key 原样塞进
  HiveConf"的确定语义，而 `hive.server2.thrift.port` 正是 HiveConf 的 key。
  `spark.hive.*` 在 Spark 3.5 里**没有等价的转发** —— 写了不报错、也不生效，
  而且**恰好默认值就是 10000，所以这种错不会当场暴露**，只在你改端口时才发现没生效。
- **`bind.host` 用 `0.0.0.0` 而不是 pod IP**：pod 重建后 IP 会变，绑 IP 的话 Service 后面的
  连接会打到旧 IP 上，表现为"重启后第一次查询报连接被拒"。

### `singleSession=false`

每个 JDBC 连接一个独立 Spark 会话。设成 `true`（单会话）会让所有调用方共用同一个会话的
临时视图与配置 —— 一个页面改了 `spark.sql.shuffle.partitions`，另一个页面的查询就跟着变。
**这种跨请求的隐式状态是最难查的一类问题**，所以宁可每连接一个会话。

`spark.sql.shuffle.partitions=64`：点查会扫 `dws_user_profile` 那种百万行快照表，
默认 200 个 shuffle 分区在小集群上纯属浪费调度，64 够把单机 2 核喂饱又不至于让每个任务只有几 KB。

### 资源与更新的两个约束

- `requests 1/2Gi、limits 4/6Gi`：这个 namespace 有 LimitRange 约束 requests/limits 的比值
  （memory ≤ 4、cpu ≤ 16）。写成 `1Gi/6Gi`（比值 6）的话 **pod 根本创建不出来**，
  而 Deployment 上只会显示 `FailedCreate`。
- `strategy: Recreate`：单副本。滚动更新期间新旧两个 STS 会各占 3G 堆，在这个 namespace 的
  配额下很容易把下一批 pod 挤成 Pending。Recreate 换来的是"更新时短暂不可用"，
  而这条路径本来就是**可选组件**（关闭时 `analytics-api` 照常工作）。

---

## Prometheus 抓的是 4040，不是 10000

```yaml
annotations:
  {{- include "db-course.metrics" (dict "port" "4040" "path" "/metrics/prometheus" "Values" $.Values) | nindent 8 }}
```

Spark UI 兼 Prometheus 端点在 **4040** 的 `/metrics/prometheus`（由
`spark.ui.prometheus.enabled=true` 打开）。**Thrift 端口 10000 说的是二进制 Thrift 协议**，
对它发 HTTP GET 只会失败 —— 而"抓取一直失败"在 Grafana 上表现为一片空白，
没人会去怀疑注解本身写错了端口。这是一个典型的"错了也看不出来"。

对照：应用侧的 `analytics-api` 走 Micrometer 暴露 `/actuator/prometheus`，
里面有 `analytics_query_duration_seconds{source,operation}` 这张直方图 —— 快慢两条路径
可以在同一个面板上对照。

---

## `SPARK_JDBC_URL` 怎么从 ConfigMap 走到 API

```mermaid
flowchart LR
    CM["ConfigMap db-course-config<br/>spark-thrift-jdbc:<br/>jdbc:hive2://spark-thrift-svc:10000/default"]
    ENV["analytics-api 容器<br/>env SPARK_JDBC_URL"]
    YML["application-prod.yml<br/>analytics.spark.jdbc-url: ${SPARK_JDBC_URL:}"]
    SVC["SparkQueryService<br/>@Value(&quot;${analytics.spark.jdbc-url:}&quot;)"]
    CM --> ENV --> YML --> SVC
```

- URL 写在 ConfigMap `db-course-config` 的 `spark-thrift-jdbc` 键里
  （`jdbc:hive2://spark-thrift-svc:10000/default`），由 `analytics-api` 的
  `valueFrom.configMapKeyRef` 注入成环境变量 `SPARK_JDBC_URL`。
- **默认值为空**（`${SPARK_JDBC_URL:}`）。空的时候：
  - 快路径**全部照常工作**；
  - 点查接口返回 **503**；
  - `/api/health` 把 `spark_thrift` 报成 `NOT_CONFIGURED`（而不是含糊的"未检查"）。
- `HealthController` 的三个检查都是**真实探活**：MySQL 跑 `SELECT 1`、Redis 发 `PING`、
  Spark 开一个会话跑 `SELECT 1`。任一 `DOWN` 时总体 `overall_status` 为 `DEGRADED`，
  但 API 不会因此不健康 —— 慢路径挂了不该拖垮整个服务。

---

## 护栏在服务端：`guard()` 的四道闸门

留存页上那个只读 SQL 控制台把一条 SQL 送到一个**能读整个数仓**的引擎上，所以护栏在
`SparkQueryService.guard()` 里。任何一条不满足就拒绝执行，而不是"尽力而为地修一修"。

| # | 闸门 | 实现 | 挡住什么 |
|---:|---|---|---|
| 1 | **只读** | 必须以 `select` 开头；拒绝分号、拒绝注释、拒绝 `WITH` | `SELECT …; DROP …` 这类伪装 |
| 2 | **库白名单** | 每个 `FROM`/`JOIN` 的表都必须是 `库.表`，库 ∈ `{dws, ads, dwd}` | `ods`、`t_job_run_stats` 这些根本不在可达范围内 |
| 3 | **强制 `LIMIT`** | 没写就补 `LIMIT maxRows`，并用 `Statement.setMaxRows` 硬截断 | "SELECT 全表" |
| 4 | **查询超时** | `setQueryTimeout(queryTimeoutSeconds)` | 一条没加分区谓词的查询占着会话不放 |

几处细节值得单独看：

- **为什么连注释都拒绝。** 不是为了好看：`SELECT … --` 之后换行的内容在某些解析器里会被
  忽略，这是绕过关键字检查最省事的办法。合法查询不需要注释。
  （尾部的一个 `;` 会被先剥掉，剥掉之后**再出现**分号就拒绝。）
- **为什么拒 `WITH`。** CTE 的名字（`WITH t AS (…) SELECT … FROM t`）在 `FROM` 后面不是
  `库.表` 的形状，库白名单就形同虚设 —— 与其为它写一套 CTE 名解析，不如直接不允许，
  用子查询表达同样的意思。
- **关键词匹配用词边界 `\b`。** 所以 `create_time` / `set_id` 这类列名不会误伤
  （`create` 后面是 `_`，仍是词内字符）。宁可偶尔误拒一条合法查询（用户会立刻看到原因），
  也不要漏过一条写操作。
- **两道截断一起用。** SQL 里补的 `LIMIT` 在 **Spark 侧**生效（让引擎少算），
  `setMaxRows` 在**客户端**生效（拦住"结果集本身就有千万行"把 API 的堆撑爆）。
  只做一道都拦不住。

### 为什么不用连接池

用 HikariCP 就得给一条 `connectionTestQuery`，而在 Hive/Spark 驱动上 **`SELECT 1` 是一次
真正的 Spark 作业**（要起 job、分配资源、返回结果），不是 MySQL 上那种零成本的探活 ——
于是"借一条连接"变成几百毫秒起步。STS 自己已经维护着会话，驱动侧的开销只在建 TCP + openSession，
所以这里直接用 `DriverManager`，并发用 `Semaphore(4, fair)` 限住：
拦住的是"一个页面同时打开 50 个 Spark 作业"这种更现实的风险。**超出就排队（可见），
把 STS 打挂是不可见的。**

> 注意 `data-flow.md` 里说 API 用 HikariCP 连 STS，那是描述上的简化：
> HikariCP 连的是 **MySQL**（`application-prod.yml` 的 `spring.datasource.hikari`），
> Spark 这条路是 `DriverManager` + 信号量。代码是本实验的准。

### 时区：`normalize()` 把 JDBC 时间类型换成 `java.time`

不换的话 Jackson 走 `java.sql.Timestamp` 的默认序列化，输出里会带上驱动的时区解释 ——
数据集全程 UTC，而容器默认时区是 Asia/Shanghai，**同一条事件时间在两个接口里会差 8 小时**。
换成 `LocalDateTime` 就没有时区可漂。

### 为什么"前端校验"不算护栏

前端可以做输入校验（提示"只允许 SELECT"），但**前端校验挡不住 `curl`**：任何人拿到地址就能
直接 POST 一条 SQL。所以规则必须在服务端强制，前端那句提示只是把规则讲给用户听。
页面上的原话就是：

> 护栏是服务端强制的……这些不是前端校验 —— 前端校验挡不住 curl。

被拒绝时返回码是有区分的（`GlobalExceptionHandler`）：

| 异常 | HTTP | 何时 |
|---|---|---|
| `IllegalArgumentException` | **400** | SQL 没过护栏、参数越界 |
| `IllegalStateException` | **503** | STS 未配置（`jdbc-url` 为空）、并发已满、查询失败 |
| 其它 | 500 | 未预期 |

---

## 那个 `hive-jdbc` 的坑：报错离根因很远

`db-course-analytics/pom.xml` 里 hive-jdbc **必须**带 `standalone` classifier：

```xml
<dependency>
    <groupId>org.apache.hive</groupId>
    <artifactId>hive-jdbc</artifactId>
    <classifier>standalone</classifier>
    <version>${hive.version}</version>
    <exclusions>
        <exclusion><groupId>*</groupId><artifactId>*</artifactId></exclusion>
    </exclusions>
</dependency>
```

- 普通 `hive-jdbc` 的 pom 会把**整个 HiveServer2 服务端栈**拖进来
  （`hive-service` / `hive-llap` / `hadoop-yarn` / jetty 9.3.20 …，实测 356 个 jar）。
  对一个"只会开 socket 说 Thrift"的客户端毫无用处。
- 其中 `apache-jsp-9.3.20.jar` 的 `META-INF/services` 里注册了一个
  `org.apache.juli.logging.Log` 的 provider（`JuliLog`），Tomcat 启动时 `LogFactory`
  会去加载它，于是：

  ```
  ServiceConfigurationError: … JuliLog could not be instantiated
    → NoClassDefFoundError: Could not initialize class …LogFactory
    → tomcatServletWebServerFactory 建不出来 → 容器 CrashLoopBackOff
  ```

- **这个故障的表现离根因很远**：报的是 Tomcat 起不来，根因是一个 JSP 桥接 jar。
  换回普通版本就是重新踩一遍。

两个连带细节：`standalone` 是官方 shaded 单 jar，自身实例化那些类、不再依赖谁；
`*:*` 排除只是把它的 pom 依赖声明一并切掉（否则 Maven 仍会解析并下载那一串 transitive）。
`<version>` 必须**显式写**：根 pom 的 `dependencyManagement` 管的是
`groupId:artifactId:type:classifier` 这个四元组，带上 `standalone` 之后就和被管理的那条对不上，
少了这行报的是 `'dependencies.dependency.version' … is missing` —— 看起来像"忘了写版本"，
实际是 classifier 让它脱离了版本管理。

---

## 怎么验证

> 下面统一用 `http://test2.bbt.sspu.edu.cn`（前端 host，nginx 把 `/api/` 原样转发给
> `analytics-api-svc:8081`）。API 也可以直接走 `ad.cdp.bbt.sspu.edu.cn`。

### 1. 慢路径确实是"秒级"

```bash
# 单用户点查：四张不同粒度的表分别查（快照画像 / 留存标记 / 逐日明细 / 近期订单）
time curl -s 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/user/u_000000000001?days=90&recentOrders=20' | head -c 400
```

响应里的 `source` 恒为 `"spark"`，`elapsedMs` 是**刻意**留的，`note` 会说明
"这条路径没有预聚合……耗时比其它接口高两三个数量级是设计使然，不是故障"。

```bash
# 快路径同一个页面上的队列留存：毫秒
time curl -s 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/cohort?from=2026-09-01&to=2026-11-25&maxDayN=30' | head -c 400
```

两个 `time` 差两三个数量级，就是这门课要对照的东西。

!!! tip "`days` 参数不只是"看多少天""
    `dws_user_daily` 和 `dwd_order` 都是**按 `dt` 分区**的。`WHERE user_id = ? AND dt >= ?`
    里的日期谓词是这条查询能在几秒内返回的**全部原因**（分区裁剪）。把谓词去掉，
    同一个查询会从秒级变成分钟级。前两张表（`dws_user_profile` / `dws_user_retention`）
    是无 `dt` 的全量快照，只能全扫 100 万行 —— 这是"同一张表、加不加时间谓词差一个数量级"
    最直观的一次演示。

### 2. 亲手撞一次护栏

```bash
# 写操作 → 400
curl -s -o /dev/null -w '%{http_code}\n' -X POST \
  'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "DROP TABLE dws.dws_user_profile"
```

```bash
# 库不在白名单（ods 不可达）→ 400
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT count(*) FROM ods.events"
```

```bash
# 没写库名 → 400；多语句 / 注释同样 400
curl -s -o /dev/null -w '%{http_code}\n' -X POST \
  'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT user_id FROM dws_user_profile"
```

```bash
# 合法查询：没写 LIMIT，服务端补上（响应的 rows 至多 max-rows=1000，truncated 标记是否截断）
curl -s -X POST 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/query' \
  -H 'Content-Type: text/plain' \
  --data-binary "SELECT user_id, order_cnt, total_amount FROM dws.dws_user_profile ORDER BY total_amount DESC"
```

前三条都是 **400**，响应体里带着具体原因（"SQL 里不允许出现 DROP"、"库 ods 不在白名单内……"
"表 dws_user_profile 没写库名……"）。最后一条返回 200，且 `columns` / `rows` / `truncated`
三个字段齐备 —— `truncated` 为 true 就是"服务端帮你截断了"。

### 3. 关掉 STS 时快路径不受影响

```bash
helm upgrade db-course deploy/helm/db-course -n advisor-bbt \
  --reuse-values --set app.sparkThrift.enabled=false

curl -s 'http://test2.bbt.sspu.edu.cn/api/health'
# spark_thrift: NOT_CONFIGURED；overview / cohort 等快路径接口照常毫秒返回
curl -s -o /dev/null -w '%{http_code}\n' 'http://test2.bbt.sspu.edu.cn/api/analytics/retention/user/u_000000000001'
# 503
```

`/api/health` 的三个检查（mysql / redis / spark_thrift）是真实探活：把 Redis 停掉，
`redis` 会变 `DOWN`、`overall_status` 变 `DEGRADED`，但 API 继续服务 —— 缓存是加速器不是数据源。

### 4. 两条路径在同一个直方图里

```bash
curl -s 'http://test2.bbt.sspu.edu.cn/actuator/prometheus' | grep analytics_query_duration
```

`analytics_query_duration_seconds{source="mysql"}` 与 `{source="spark"}` 的分布会明显错开 ——
把这一对指标放进 Grafana 看板的同一个面板，是"快慢对照"最省事的持续观测方式。

---

## 观察与思考

1. `local[2]` 的 STS 同时只跑 2 个 task。`Semaphore` 限的是"同时几个 Spark 查询"（默认 4），
   而不是"几个 task"。两个数都调成 1 会怎样？调成 64 又会怎样？
2. 库白名单是 `{dws, ads, dwd}`。如果算子需要 `ods`，白名单该不该放开？
   （提示：`ods` 里有什么，STS 现在的内存是多大）
3. `guard()` 拒绝注释、拒绝 `WITH`、拒绝分号。有没有一条**合法**查询会因此被拒？
   如果有，你是愿意改护栏，还是让用户改写法？
4. `HealthController` 里 Spark 的探活是"开一个会话跑 `SELECT 1`"，而 `SparkQueryService`
   偏偏**不用连接池**就是因为这条语句很贵。这两处矛盾吗？各自的取舍是什么？

---

到这里八个实验就串完了：[实验 5](./05-spark-dwd.md) 把两腿数据合成明细，
[实验 6](./06-spark-dws.md) 卷成用户 / 餐厅粒度宽表，[实验 7](./07-spark-ads.md) 收敛成
九张分析结果表并落进 MySQL，本实验用一条刻意不优化的慢路径把两者摆在一起。
分层职责的全局视角见 [数据流全景](../architecture/data-flow.md)。
