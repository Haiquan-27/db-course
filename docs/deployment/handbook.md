# 自行部署与打包（进阶 · 可选）

!!! abstract "本页定位"
    集群环境通常已预置、镜像由 CI 直出，日常只需跑作业与查数——那部分见[数据流全景](../architecture/data-flow.md)。
    本页面向**从零部署、打包、运维**：Helm chart 结构、存储基座、建表 hook、打包与镜像、
    作业提交、本地单机路径、以及排障清单。

---

## 1. 前置

| 工具 | 要求 | 用途 |
|---|---|---|
| `kubectl` | 与集群版本匹配 | 操作 K8s 资源 |
| `helm` | v3+ | 装 chart |
| `kubeconfig` | 指向 BBT 集群（Rancher `bbt.sspu.edu.cn`） | 文件通常叫 `teacher.yaml` / `student.yaml` |
| 镜像仓库凭据 | `harbor.bbt.sspu.edu.cn/sspu` | 拉 `analytics-api` / `analytics-frontend` / `dataset-replayer` 等镜像 |
| JDK 17 | `java-17-openjdk` | **Spring Boot 应用**（analytics-api）构建 |
| JDK 8 | `java-1.8.0-openjdk` | **大数据作业**（Spark / Flink）构建 |

```bash
# Spring Boot 应用
export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64
mvn clean package -DskipTests

# 大数据作业（Spark / Flink）
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64
mvn clean package -DskipTests
```

---

## 2. Helm chart 结构

集群部署由**一个 chart** 驱动，位置 `deploy/helm/db-course/`：

```
deploy/helm/db-course/
├── Chart.yaml                  # chart 元信息（name=db-course）
├── values.yaml                 # 全局默认值：storage / image / infra / app / ingress
├── profiles/
│   ├── infra.yaml              # 中间件层开关
│   └── app.yaml                # 应用层开关
├── files/
│   ├── hive/hive-ddl.sql       # Hive DDL（与 config/hive-ddl.sql 逐字节一致，CI 有 diff 检查）
│   └── schema/analytics.sql    # MySQL 的 ADS 表 DDL
└── templates/
    ├── _helpers.tpl            # 命名约定（namespace / warehouseRoot / svc 名 / FQDN / 库名 / topic）
    ├── _monitoring.tpl         # Prometheus 抓取注解
    ├── configmap.yaml
    ├── secrets.yaml            # Secret db-course-secrets（MySQL / S3 凭据）
    ├── app/                    # 应用层资源
    ├── infra/                  # 中间件层资源
    ├── hooks/                  # 建表 / 建前缀的 init Job
    └── networking/             # Ingress + Traefik IngressRoute
```

两个 profile 的开关（`values.yaml` 里对应字段的默认值都是 `false`，靠 profile 打开）：

- **`profiles/infra.yaml`** 启用 `infra.kafka` / `infra.hbase` / `infra.zookeeper`（`templates/infra/`）。
- **`profiles/app.yaml`** 启用 `app.mysql` / `app.redis` / `app.hiveMetastore` /
  `app.analyticsApi` / `app.analyticsFrontend`（`templates/app/`）。
  其中 `app.replayer` 与 `app.sparkThrift` **在 profile 里显式设为 `false`** —— 它们是可选的常驻组件，
  需要时打开。

一套完整环境要**两个 profile 一起** apply：

```bash
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt --create-namespace \
  -f deploy/helm/db-course/profiles/infra.yaml \
  -f deploy/helm/db-course/profiles/app.yaml
```

`deploy/helm/deploy-infra.sh` 是这套命令的壳（`--infra` 只装中间件、`--all` 装全套、`--rebuild` 先 dry-run、
`--status` 看状态）。

**命名约定**（`templates/_helpers.tpl`）：namespace 直接用 release 的 namespace；同 namespace 内服务用**短名**
互访 —— `mysql-svc`、`redis-svc`、`kafka-svc`、`hbase-master-svc`、`hive-metastore-svc`、
`analytics-api-svc`、`analytics-frontend-svc`、`spark-thrift-svc`。
跨 namespace 或从集群外访问时才需要 FQDN（`<svc>.<ns>.svc.<clusterDomain>`，本集群后缀是 `sspu.local`）。

---

## 3. 存储基座：数仓在 NFS 共享卷上，对象存储只放产物

**数仓落在一块 NFS 共享卷上**（PVC `warehouse-nfs`），每个要碰数仓的 pod 都把它挂在
**同一个绝对路径**，所以表的 LOCATION 就是一个本机路径：

```
file:///warehouse
```

外部 HDFS 已下线，集群里**没有 NameNode / DataNode**。对象存储（S3 网关）没有退役，
但它只承担**产物分发**：410 MB 的 Spark 发行包、CI 推上去的作业 jar、Flink 的检查点/保存点。
要点：

- **挂载点必须处处一致**：`file:///...` 是本机路径，没有网关可以兜底 —— 卷忘了挂不会报错，
  只会看到空目录。表现最隐蔽的是 Spark Thrift Server：表都在、查询也返回，每张表都是空的。
  所以 `values.yaml` 的 `storage` 一节把这条写在最前面，`storage-init` hook 也是最早的报警点。
- **卷本身由 `deploy/k8s/warehouse-pvc.yaml` 声明**（chart 只引用 `storage.warehouse.claim`，
  不创建它）；这块 SC 默认 `reclaimPolicy: Delete`，所以 apply 之后要把 PV 改成 `Retain` ——
  否则一次误删 PVC 就是整个数仓连同 30 天分区一起没，只能重跑七个 stage 从数据集重建。

  ```bash
  kubectl apply -f deploy/k8s/warehouse-pvc.yaml
  kubectl patch pv "$(kubectl get pvc warehouse-nfs -n advisor-bbt -o jsonpath='{.spec.volumeName}')" \
    -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
  ```
- **写数仓的进程一律 `fs.permissions.umask-mode=000`**：这块盘上 hive 镜像（uid 1000）、
  spark 镜像（`gosu` 之后 uid 185）、Flink（root）三种身份都会建目录，而 NFS 不做 uid 映射。
  新建目录 777，建库建表那一侧再补一次 `chmod 0777`。
- **凭据在 Secret 里**：`db-course-secrets` 存 `s3-access-key` / `s3-secret-key`、`mysql-root-password` 等。
  chart 里的 `core-site.xml`（ConfigMap）**不写明文密钥**，只留
  `__S3_ACCESS_KEY__` / `__S3_SECRET_KEY__` 占位符，容器启动时用 Secret 里的环境变量 `sed` 替换。
  这份 core-site.xml 现在只服务"从对象存储取产物"。
- **数据集在另一块只读 PVC 上**：`offline-dataset-nfs`（挂载点 `/data`，配置项 `storage.dataset.claim`）。
  回放器与 Spark 装载作业**只读挂载**它 —— 数据集本来就在同一个 namespace 里，
  拷一份 71 GB 的副本只会多出一个需要同步的副本。
- **HBase 例外**：BulkLoad 要往 RegionServer 的本机路径写 HFile（对象存储没有 rename / append 语义），
  所以 HBase 走单进程 + 本地 PVC 盘（见 `templates/infra/hbase.yaml`）。

!!! note "本地 docker-compose 用的是 HDFS"
    见第 7 节：`config/docker-compose.yml` 那套本地栈用 `hdfs://namenode:9000` 当基座。
    集群那份 DDL 写的占位前缀正好也是 `hdfs:///warehouse`，hook 会把它换成集群的
    `file:///warehouse` —— 所以同一份 DDL 两边都能跑。这是刻意的：本地不装共享卷也能把链路跑通。

---

## 4. 建表由 hook 负责

**没有"建表脚本"**，这是有意的：建表 / 建前缀由 chart 的 Helm hook 负责，且 `helm upgrade` 每次都会重跑
（DDL 全是 `CREATE … IF NOT EXISTS`，重跑无害）。四个 init Job 按 `helm.sh/hook-weight` 依次跑：

| Job | 建什么 | weight |
|---|---|---|
| `db-course-storage-init` | 数仓卷上建 `ods` / `hive-warehouse` 两个目录（并 `chmod 0777`）；顺带在对象存储上建 `jars` / `flink-checkpoint` 两个产物前缀、验证端点与凭据 | 1 |
| `db-course-hbase-init` | HBase 命名空间 `dim` + 四张表：`dim:user` / `dim:restaurant` / `dim:item` / `dim:id_map`（设备→用户映射） | 2 |
| `db-course-mysql-init` | MySQL 库 `db_course_analytics` + ADS 表（`files/schema/analytics.sql`） | 3 |
| `db-course-hive-init` | Hive `ods/dwd/dws/ads` 四库 + 各层表（`files/hive/hive-ddl.sql`） | 4 |

**Hive DDL 由 hive 镜像执行，不用 spark-sql**：那个镜像才带 Hive CLI、metastore 配置，也挂了数仓卷。
hook 里 `sed` 把 DDL 里的占位前缀 `hdfs:///warehouse` 换成 chart 的 `warehouseRoot`
（集群上就是 `file:///warehouse`）。

!!! warning "有两份文件必须逐字节一致"
    `config/hive-ddl.sql`（给本地 docker-compose 用）与 `deploy/helm/db-course/files/hive/hive-ddl.sql`
    （给集群 hook 用）必须**逐字节一致** —— CI 的 `guard-no-legacy-refs` 里有一条 diff 检查，改一份忘了
    另一份会红。两份漂移的后果是"手工跑出来的表和集群里的表列不一致"，而且是位置匹配、不报错。

**想只重跑建表而不动其它资源**：删掉带 hook 标签的 Job，再 upgrade（hook 会被重新触发）：

```bash
kubectl delete job -n advisor-bbt -l 'helm.sh/hook' --ignore-not-found
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt \
  -f deploy/helm/db-course/profiles/infra.yaml
```

---

## 5. 打包与镜像

CI 定义在 `.gitlab-ci.yml`，**七个 stage 按序**：

```
build → package-base → integration-test → package → audit → deploy → docs
```

- **build**：Maven 打后端（`db-course-analytics` / `db-course-spark` / `db-course-flink` 三个 jar）、
  前端 `npm run build`、回放器单测。`backend-test` 是 `allow_failure`，不阻塞镜像。
- **package-base**：基础镜像（`openresty-prometheus`）。
- **integration-test**：Testcontainers 真实后端测试（MR 上自动、master 上手动）。
- **package**：Kaniko 构建镜像并推 `harbor.bbt.sspu.edu.cn/sspu/`，**master 直出**（同一 commit 打
  `$CI_COMMIT_SHORT_SHA` 与 `latest` 两个 tag）。镜像包括 `analytics-api` / `analytics-frontend` /
  `dataset-replayer` / `kaggle-uploader`。
- **audit**：`guard-no-legacy-refs` —— 全仓扫已删除模块/中间件的残留引用、并检查两份 Hive DDL 是否一致。
  排在 `package` 之后：镜像照常构建，但残留引用会挡住手动 deploy。
- **deploy**：`deploy-chart-infra` / `deploy-chart-app`（Helm 装 chart）、`deploy-analytics-api` /
  `deploy-analytics-frontend`（`kubectl set image` 滚动更新）。全部**手动触发**。
- **docs**：`mkdocs build --strict` 构建文档站（GitLab Pages）。

**jar 的分发**：`upload-jars-to-s3` 这个 job 把 Spark / Flink 的作业 jar 传到 `s3://db-course/jars/`。
作业正是从这里取 jar 的 ——
Spark 走 `spark-batch-common.yaml` 里 initContainer 的 `-copyToLocal`（回退内网 Nexus），
Flink 走提交 Job 里 initContainer 的 `-copyToLocal`。HDFS 已下线，jar 不再放 HDFS。

```bash
# 本机镜像构建（不走 CI）时，CI 专用 Dockerfile 是轻量的单阶段：
#   Dockerfile.ci.analytics-api / Dockerfile.ci.analytics-frontend
# 它只把 CI 已经打好的产物 COPY 进运行时镜像。
```

---

## 6. 提交作业

### 6.1 Spark 批处理

```bash
# 共享前置：ServiceAccount/RBAC、executor pod 模板、取产物用的 S3 连接配置、driver 包装脚本。先 apply 一次。
kubectl apply -f deploy/k8s/spark/spark-batch-common.yaml

# 按依赖顺序跑七个 stage（默认窗口是「昨天」这一天）
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1

# 只跑一层 / 只看会写什么 / 提交就走
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-7 --dt-to today-1
bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run
bash scripts/jobs/run-stage.sh dws-build --no-wait
```

`run-stage.sh` 把 pod spec 的 95%（`deploy/k8s/spark/spark-stage-job.yaml.tmpl`）填参后 apply 成同名 Job，
再轮询 Job condition 报结果。**每个 stage 真正不同的东西**（类名、参数、资源、是否挂数据集卷）
都集中在脚本顶部的 `case "$STAGE"` 里。数仓那个卷不在这张表里 —— 每个 stage 都挂。
日期写法认 `today` / `today-N` / `yyyy-MM-dd`。

!!! warning "动了某一层的列，就得先把那张表删掉再跑"
    `SparkSupport.ensureTable` 遇到列漂移会**直接抛错**（这是故意的守门，不要绕过）——
    表壳是作业用 `CREATE TABLE IF NOT EXISTS` 建的，列定义跟着 SELECT 走：加了列不重建
    表壳，作业就起不来；重建了表壳却只补下游那一层的分区，则是"跑起来、数字不对"。

    ```sql
    DROP TABLE dws.dws_user_daily;                                    -- 受管表：重跑这一层重建，数字才跟着新口径
    ALTER TABLE ods.track_stream ADD COLUMNS (user_id_mapped STRING);  -- 外部分区表：只动表壳，文件不碰
    ```

    `ods.track_stream` 也可以直接 `DROP TABLE`，再由 `hive-init` hook 按 DDL 重建（外部分区表，
    文件留在卷上）。判据是 `DESCRIBE FORMATTED <表>` 里的列与作业 SELECT 出来的列对不上。

### 6.2 Flink 实时作业

Flink 作业提交到**常驻的 session 集群**（`flink-jobmanager` / `flink-taskmanager`）。提交是一次性动作，
用一个 Job 描述、`kubectl apply` 触发：

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
kubectl logs -n advisor-bbt -l app=flink-submit --tail=100
```

该 Job 里有 initContainer 从 `s3a://db-course/jars/` 取 flink 作业 jar、并建好 `track-clean` topic；
主容器用 `flink run -d` 把 `com.db.course.flink.TrackEventEtlJob` 提交到 `flink-jobmanager:8081`。

!!! warning "先跑 `id-map` 和 `dim-to-hbase`，再提交 Flink"
    作业里的 id-mapping 要查两张 HBase 表：`dim:id_map`（按设备补回匿名 `user_id`）和
    `dim:*` 维表（盖属性列）。**表不存在时每条事件都走空查** —— 不报错，只是 `user_id_mapped`
    全空、富化列全是 null。所以顺序是：`id-map`、`dim-to-hbase` 先跑完，再 `kubectl apply` 这个 Job。

!!! warning "改过作业代码之后，`kubectl apply` 不会换掉正在跑的那个作业"
    提交 Job 是一次性的：`kubectl apply` 到已存在的 Job 只是 no-op，而 session 集群里
    那个**旧作业还在跑**（用的是旧 jar 的代码）。重新上线要走三步：

    ```bash
    kubectl delete job -n advisor-bbt flink-track-etl-submit --ignore-not-found
    kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml   # initContainer 从 S3 取新 jar
    # 旧作业先停：Flink Web UI（flink-jobmanager:8081）里 Cancel，
    # 或 kubectl exec 进 jobmanager 用 flink cancel <jobId>
    ```

    顺序上先 cancel 再提交更好：否则两版作业会同时写到同一批 sink
    （MySQL 的 `t_rt_*` 是 upsert 会互相覆盖，Redis 计数会双算，Parquet 会出两份文件）。

### 6.3 实时腿上线：一个不能换的顺序

链路是 `回放器写日志 → Flume TAILDIR → Kafka track-raw → Flink → Parquet / MySQL / Redis`。
**每一步都有一种"不报错的失败"**（空查、空分区、auto-create 的 1 分区、冻结的水位线），
所以顺序固定，最后一段是验收 —— 只看 pod `Running` 等于没验。

**1. 前置（缺了不会报错，只是结果为空）**

```bash
bash scripts/jobs/run-stage.sh id-map        --dt-from today-30 --dt-to today-1
bash scripts/jobs/run-stage.sh dim-to-hbase  --dt-from today-30 --dt-to today-1
```

这两条建的是 HBase 的 `dim:id_map` 与 `dim:user|restaurant|item`。缺 `dim:id_map`，
`user_id_mapped` 永远为空；缺维表，富化列全是 `null` —— 作业照样 RUNNING。

Kafka 的两个 topic 由 chart 的 hook `db-course-kafka-topics-init` 在 `helm upgrade` 时建好
（`track-raw` 16 分区 / `track-clean` 8 分区）。确认一次，**分区数必须是 16**：

```bash
kubectl exec -n advisor-bbt kafka-0 -- \
  kafka-topics --bootstrap-server localhost:9092 --describe --topic track-raw | head -1
```

**2. 先提交 Flink，再喂数据**

作业用 `--start-position group-offsets`：topic 里已经有数据时，它从**末尾**开始消费，
前面那批就不进 ODS 了。所以顺序是 Flink 先就位、回放器后开。

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
kubectl logs -n advisor-bbt -l app=flink-submit --tail=100
```

**3. 打开回放器（默认是关的）**

```bash
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt \
  -f deploy/helm/db-course/profiles/infra.yaml \
  -f deploy/helm/db-course/profiles/app.yaml \
  --set app.replayer.enabled=true \
  --set app.replayer.dtFrom=2026-11-25 --set app.replayer.dtTo=2026-11-25
```

`--set` 只是这一次生效；要长期开着，就在 `profiles/app.yaml` 里把 `app.replayer.enabled`
改成 `true` 并写死 `dtFrom/dtTo`。参数含义见 `values.yaml` 的 `app.replayer`：
`speed` 是回放倍速（`3600x` = 一秒回放一小时），`tables` 默认 `events,orders`，
`loop` 打开后放完再从头来。

**4. 验收（四个 sink 都要有东西）**

```bash
# (a) Flume 真的在采：日志里应有 TAILDIR 的 filegroups 与 KafkaSink 配置回显，
#     之后是逐文件的 "Taildir source completed" / sink 批次。
kubectl logs -n advisor-bbt deploy/dataset-replayer -c flume --tail=80

# (b) Kafka 在进数据（这是最快的一条：有消息就说明回放器+Flume 通了）
kubectl exec -n advisor-bbt kafka-0 -- \
  kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic track-raw --max-messages 3 --timeout-ms 20000

# (c) Flink 落 MySQL 的实时表（处理时间窗口，5 分钟滚一次）
kubectl exec -n advisor-bbt mysql-0 -c mysql -- mysql -uroot -proot db_course_analytics -e \
  "select dt,event_name,cnt,updated_at from t_rt_event_stats_daily order by updated_at desc limit 10;"

# (d) Redis 的在线设备 HLL（key = track:online:<dt>:<hour>，UTC）
kubectl exec -n advisor-bbt redis-0 -- \
  sh -c 'for k in $(redis-cli --scan --pattern "track:online:*" | head -3); do echo "$k $(redis-cli pfcount $k)"; done'
```

Parquet 那一路（`ods.track_stream`）要几分钟才滚出一个文件 —— 它由 Flink 的
`FileSystem` sink 按 checkpoint 间隔写，别拿它当第一验收点。

**关掉回放器**：`--set app.replayer.enabled=false` 再 upgrade（`strategy: Recreate`，
旧 pod 先退）。Flume 的 TAILDIR 位点在 pod 内的 emptyDir 里，pod 重建时日志也一起没了，
不会重复投递。

---

## 7. 本地 / 单机路径

### 7.1 本地中间件栈

`config/docker-compose.yml` 是一套**本地开发栈**，能起的组件（被删掉的中间件不要再找）：

MySQL 8.0、Redis 7.2、ZooKeeper（Confluent 7.5）、Kafka（Confluent 7.5）、
HDFS（NameNode + DataNode，bde2020）、Hive Metastore（bde2020 2.3.2）、HBase（dajobe 2.5.5）、Flume 1.11。

```bash
cd config && docker compose up -d
docker compose logs -f
docker compose down -v      # 注意：会删掉所有数据卷
```

与集群的两处差异（都写在 compose 文件头部注释里）：

- **存储基座不同**：本地用 `hdfs://namenode:9000`（容器里的 HDFS），集群用 NFS 共享卷上的
  `file:///warehouse`。两边跑的是**同一份 Hive DDL**：里面写的 `hdfs:///warehouse/...` 是占位前缀，
  hook 会替换成集群那个地址。
- **Kafka topic 要手动建**：compose 里 `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`，
  用 `config/kafka-setup.sh` 建 `track-raw`（16 分区）和 `track-clean`（8 分区）。

### 7.2 文档站

```bash
mkdocs serve     # 本地预览（源码在 docs/，配置 mkdocs.yml）
```

---

## 8. 排障清单

写成"症状 → 根因 → 怎么确认"。

### 8.1 作业/容器起不来

| 症状 | 根因 | 怎么确认 |
|---|---|---|
| Spark 的 driver / executor pod 一直 `Pending` 或 `FailedCreate` | driver 的 `requests/limits` 比值超过 namespace LimitRange（memory ≤ 4）；或 executor 的 `EXEC_CORES/EXEC_MEM` 对不上 pod 模板的 limits | `kubectl -n advisor-bbt describe pod <pod>` 看事件里的 `FailedCreate`；把资源对回 `run-stage.sh` 顶部注释与 `spark-batch-common.yaml` |
| 整个节点上的 pod 被驱逐 | 回放器写日志的 `emptyDir` 撑满节点磁盘 | 日志文件滚动 + `deletePolicy=immediate` 读完即删 + `log-gc` 容器回收孤儿 `.tmp`/积压 `.log`（见 `replayer.yaml` 与 `files/log-gc/log-gc.js`）。确认 emptyDir 的 `sizeLimit`（现为 2Gi） |
| api 容器 `CrashLoopBackOff`，日志里看不到任何应用代码，栈全是 `org.springframework.boot.loader.*` | Spring Boot 3.2.0 的嵌套 jar 读取 bug：条目数上万的 shaded jar（`hive-jdbc-standalone`，45244 条）会算出负长度，`NegativeArraySizeException` 打死 `JarLauncher` | 确认栈顶是 `ZipContent$Loader.<init>` + `NegativeArraySizeException`；根 pom 的 `spring-boot.version` 必须在 3.2.1 以上（现在钉 3.2.12） |
| api 容器 `CrashLoopBackOff`，栈里有 `TomcatEmbeddedContext.deferredLoadOnStartup`，`ClassCastException: org.apache.jasper.servlet.JspServlet cannot be cast to jakarta.servlet.Servlet` | 同一个 shaded jar 的第二层：里面的 `org.apache.jasper.servlet.JspServlet` 是 javax 编译的，Tomcat 10 是 Jakarta EE 9；Boot 的 `shouldRegisterJspServlet()` 只看"类在不在 classpath 上"，于是把它当 JSP servlet 注册 | `application.yml` 里 `server.servlet.jsp.registered=false`（本服务没有 JSP）。**这一层只有把 loader bug 修掉之后才看得到**——3.2.0 时 JVM 根本活不到 Tomcat 启动 |
| 拉镜像失败 `ImagePullBackOff` | 镜像没推成功或 tag 写错 | `kubectl -n advisor-bbt describe pod` 看事件；确认 `harbor.bbt.sspu.edu.cn/sspu/` 下有对应 tag |

### 8.2 数据相关

| 症状 | 根因 | 怎么确认 |
|---|---|---|
| 富化列全是 null，但不报错 | Flink 提交时 HBase `dim:*` 表还不存在，id-mapping 走空查 | 先 `run-stage.sh dim-to-hbase`，再提交 Flink |
| `user_id_mapped` 全空、`identity_mapped` 一直为 0 | `dim:id_map` 没建好（`id-map` stage 没跑过，或窗口没覆盖这批设备） | 先 `run-stage.sh id-map`；Flink 日志里会打印三张表的表名，确认 `dim:id_map` 在查 |
| `track-raw` 只有 1 个分区，链路能通但吞吐上不去 | broker 的 auto-create 先于 hook 建了 topic（默认 1 分区）；`--if-not-exists` 不会改已有分区 | `kafka-topics --describe --topic track-raw`；用 `--alter --partitions 16` 补（只能增不能减） |
| 回放器 pod `ImagePullBackOff`，容器名 `flume` | `sspu/flume:1.11.0` 没构建/没推 | CI 的 `flume-image` job 是否绿；harbor 里 `sspu/flume` 的 tag 是否等于 `values.image.flume` |
| 作业报 `schema drift` / 列数不符 | `dws_user_daily`（12 列）或 `ods.track_stream`（29 列）没按新 DDL 重建 | 按 §6.1 的 warning 先 DROP / ALTER，再重跑 |
| 数字不对但接口不报错 | stage 顺序错，读到了上一次的旧分区 | 间隔一天以上重跑某层，要**从它往上把受影响的 `dt` 一起重跑**（只补 DWS 不补 DWD，DWS 会拿旧分区算新结果） |
| ODS 对账"行数对不上" | 数据集本身约 0.3% 事件重复上报（同一 `event_id` 两次） | ODS 行数必须等于 manifest 的 `tables.<t>.rows`；**去重是 DWD 层的事**，键是 `event_id` + `device_id`（其中 ~362 起/天是两台设备共用同一 id，按 `event_id` 单键去重会判错人） |
| `uv(login)` 比 `dau` 少几个人（1~6 人/天） | `dwd_event` 去重键退化成只按 `event_id`（平局随机 + 没带 `device_id`）：同一条事件在"派生 login"和"写表"两次读里归了不同的人 | 断言 `COUNT(DISTINCT user_id) WHERE event_name='login'` ≡ `COUNT(DISTINCT user_id) WHERE session_id<>''`；不相等就说明 `__ev_dedup` 的 `PARTITION BY` / `ORDER BY` 不是全序，按 §5 重跑 DWD 起 |
| 所有时间指标差 8 小时 | 数据集全程 UTC，浏览器/容器默认 UTC+8 | 分区是 UTC；前端用服务端返回的窗口，不在客户端算"昨天" |
| 所有表都是空的 / 查询返回 0 行 | 数仓卷没挂上（`file:///warehouse` 是本机路径，没有网关兜底） | `kubectl -n advisor-bbt exec <pod> -- ls /warehouse`；对比别的 pod。表也在、查询也不报错，只是没数据 |
| 写数仓目录报 `Permission denied` / `EACCES` | 写进程没设 `fs.permissions.umask-mode=000`（这块盘上 hive uid 1000、spark uid 185、flink root 混着建目录，NFS 不做 uid 映射） | 看报错目录的属主与权限；建库建表那侧还有一次 `chmod 0777`（`storage-init` hook） |

### 8.3 查询与可观测

| 症状 | 根因 | 怎么确认 |
|---|---|---|
| 某张表报 `No FileSystem for scheme "s3a"` | 说明还有东西在读写对象存储 —— 但数仓已经不在那儿了，这条通常是"某个作业的参数还写着旧路径" | 全仓搜 `s3a://db-course/warehouse`；批处理侧只剩取产物那一步用 S3，SPARK 的 classpath 里已经没有 `hadoop-aws` 了 |
| 用 `spark.hive.*` 配端口"改了没反应" | `spark.hadoop.<key>` 才会原样塞进 HiveConf；`spark.hive.*` 在 Spark 3.5 无对应转发 | 改 `spark.hadoop.hive.server2.thrift.port`（默认就是 10000，所以错了不暴露） |
| Grafana 的 Spark 面板空白 | Prometheus 抓的是 Spark UI 的 4040 端口 `/metrics/prometheus`，不是 Thrift 的 10000 | 10000 是二进制 Thrift，HTTP GET 抓不到；检查 pod 抓取注解指向 4040 |
| 单用户点查返回 503 | `analytics.spark.jdbc-url` 为空 —— Spark Thrift Server 没起 | app profile 里**默认是开的**（`app.sparkThrift.enabled=true`）；503 说明这个开关被覆盖了或 pod 没起来，看 `spark-thrift` 的 pod 和 `analytics-api` 的 env |
| 只读 SQL 控制台拒了一条看着合法的查询 | 服务端护栏：只允许单条 `SELECT`，表必须 `dws.`/`ads.`/`dwd.` 前缀，不接受 `WITH`/分号/注释 | 见 `SparkQueryService.guard`；前端校验挡不住 curl，护栏在服务端 |

### 8.4 部署类

| 症状 | 根因 | 怎么确认 |
|---|---|---|
| 集群里没有 HDFS 相关组件 | 数仓在 NFS 共享卷上（`file:///warehouse`），对象存储只用于产物分发，设计如此 | 看 `values.yaml` 的 `storage` 一节与 `templates/hooks/storage-init.yaml` |
| 改了 DDL 但集群里的表没变 | hook 只在 `helm upgrade` 时跑；或只改了 `config/hive-ddl.sql` 没同步内嵌副本 | 删 hook Job 再 upgrade（第 4 节）；并同步两份 DDL（CI 会查) |
| `helm upgrade` 卡在 hook | hook Job 在等依赖服务（metastore / HBase ZK / MySQL）就绪 | `kubectl -n advisor-bbt logs job/db-course-hive-init` 等看是哪一个 |
| **镜像明明换了，浏览器刷新还是旧页面**（改好的东西一个都不出现，看着像没上线） | 入口 `index.html` 那时没有 `Cache-Control`。它自己不带哈希、加载的是 `assets/index-<hash>.js`（每次构建换名字），浏览器就按启发式规则自算新鲜度（常见是 `(Date - Last-Modified)` 的 10%），于是一直拿旧 HTML 去要已经删掉的 chunk | 比一比"浏览器实际在跑哪个 chunk"和"pod 里 index.html 引用哪个"：`kubectl -n advisor-bbt exec deploy/analytics-frontend -- cat /usr/share/nginx/html/index.html`。不一致就是这个问题。现已在 `nginx.conf` 给 `index.html` 加了 `no-cache, no-store` |
| 某个 `assets/*.js` 报语法错误（`Unexpected token '<'` 之类） | 那时 `try_files` 把不存在的资源也兜到 `/index.html`，返回 `200 + text/html`，浏览器拿 HTML 当 JS 解析 | `curl -sI .../assets/<那个文件>` 看是不是 `Content-Type: text/html`。现已在 `nginx.conf` 加了 `location /assets/`（不写 `try_files`）⇒ 缺失资源返回 404 |
| 在跑着的前端 pod 里 `openresty -s reload` 之后，页面全打不开 | reload 后 master/worker 进程都还在、Pod 也还是 `1/1 Running`、**没有任何 error 日志**，但 80 端口没人监听；外面表现为 port-forward 报 `connection refused` | 看容器日志里 kubelet 的 `kube-probe` 那几行是不是突然不再出现（探针失败）。别在 pod 里 reload —— 改 `nginx.conf` 后走 `kubectl -n advisor-bbt rollout restart deploy/analytics-frontend`，让容器冷启动读配置。`openresty -t` 可以在 pod 里跑（只解析不生效） |
