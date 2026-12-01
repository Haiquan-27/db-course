# 中间件连接串清单

这一页是"我要连某个组件，地址写什么"的速查表。所有组件都在同一个 namespace 里，
所以集群内**用短名就够了**（不需要 FQDN）。

- **namespace**：`advisor-bbt`
- **对外入口**：`http://test2.bbt.sspu.edu.cn`（nginx ingress，`ingress.analyticsHost`）
- **集群 DNS 后缀**：`svc.sspu.local`（**不是** `cluster.local` —— 从宿主机或其它
  namespace 访问时要写全，例如 `mysql-svc.advisor-bbt.svc.sspu.local`）

## 1. 服务一览

| 组件 | 集群内地址 | 端口 | 说明 |
|---|---|---|---|
| MySQL | `mysql-svc` | 3306 | ADS 结果表 + 实时表 + Hive 元数据库 |
| Redis | `redis-svc` | 6379 | 缓存 + 实时计数 |
| Kafka | `kafka-svc` | 9092 | 消息队列 |
| Kafka（headless） | `kafka-headless-svc` | 9092 | StatefulSet 的稳定网络标识 |
| ZooKeeper | `zookeeper-svc` | 2181 | Kafka 协调 |
| HBase | `hbase-master-svc` | 16000 / 16010 / 2181 | 维表；2181 是它内嵌的 ZK |
| Hive Metastore | `hive-metastore-svc` | 9083 | Thrift 协议 |
| analytics-api | `analytics-api-svc` | 8081 | 分析 API |
| analytics-frontend | `analytics-frontend-svc` | 80 | 前端（nginx） |
| Spark Thrift Server | `spark-thrift-svc` | 10000 | 单用户点查（**默认关**） |

> 这张表不是手抄的：`deploy/helm/db-course/templates/app/` 与 `infra/` 下的模板是唯一出处，
> 改端口要改那里。渲染一遍就能核对：
> `helm template db-course deploy/helm/db-course -n advisor-bbt -f deploy/helm/db-course/profiles/infra.yaml -f deploy/helm/db-course/profiles/app.yaml | grep -A3 'kind: Service'`

## 2. 应用读的那份配置

应用**不硬编码**地址，全部来自 ConfigMap `db-course-config`：

| key | 值 |
|---|---|
| `mysql-host` / `mysql-port` / `mysql-database` | `mysql-svc` / `3306` / `db_course_analytics` |
| `redis-host` / `redis-port` | `redis-svc` / `6379` |
| `kafka-bootstrap` | `kafka-svc.advisor-bbt.svc.sspu.local:9092` |
| `hbase-zk-quorum` | `hbase-master-svc:2181` |
| `spark-thrift-jdbc` | `jdbc:hive2://spark-thrift-svc:10000/default` |
| `s3-endpoint` / `s3-bucket` | `http://s3.bbt.sspu.edu.cn` / `db-course`（对象存储只用于**产物分发**：jar / Spark 发行包 / Flink 检查点） |
| `warehouse-root` | `file:///warehouse`（数仓根：ods/dwd/dws/ads 全在它下面，落在 NFS 共享卷上） |
| `dataset-mount` | `/data` |
| `flume-kafka-topic` | `track-raw` |

```bash
kubectl get cm db-course-config -n advisor-bbt -o yaml
```

## 3. 从集群内连各组件

下面都是"起一个临时 pod 进去敲"的用法 —— 中间件没有对外暴露端口，只能在集群内连。

```bash
# MySQL（root 口令在 Secret db-course-secrets 里，chart 默认 root）
kubectl exec -it -n advisor-bbt mysql-0 -c mysql -- \
  mysql -uroot -proot db_course_analytics

# Redis
kubectl exec -it -n advisor-bbt redis-0 -- redis-cli

# Kafka：看 topic 与分区
kubectl exec -it -n advisor-bbt kafka-0 -- \
  kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic track-raw

# Kafka：从头上读 5 条（验证"实时腿真的在动"）
kubectl exec -n advisor-bbt kafka-0 -- \
  kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic track-raw --from-beginning --max-messages 5 --timeout-ms 15000

# HBase：看维表在不在
kubectl exec -it -n advisor-bbt hbase-master-0 -- hbase shell
#   list_namespace_tables 'dim'
#   count 'dim:user'
#   count 'dim:id_map'          # 设备→用户映射（id-map stage 灌）

# Hive 元数据（表和分区都记在 MySQL 的 hive_metastore 库里）
kubectl exec -n advisor-bbt mysql-0 -c mysql -- mysql -uroot -proot -e \
  "select d.NAME, t.TBL_NAME from hive_metastore.DBS d join hive_metastore.TBLS t on t.DB_ID=d.DB_ID;"
```

> **HBase 的 ZK 端口是 2181，但它和 ZooKeeper 那个 `zookeeper-svc:2181` 不是同一个实例** ——
> HBase 是单进程部署、自带内嵌 ZK，所以连它要用 `hbase-master-svc:2181`。

## 4. 提交批处理作业

批作业**不用手写 `spark-submit`**：`scripts/jobs/run-stage.sh` 会把 pod 规格、参数、
资源一起渲染成一个 Job 提交上去。

```bash
# 按依赖顺序全跑（七个 stage）
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1

# 单跑一层
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-7 --dt-to today-1

# 从中间某一步接着跑
bash scripts/jobs/run-all.sh --from dws-build --dt-from today-7 --dt-to today-1

# 只看会写什么，不真跑
bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run

# 提交就走，不等日志
bash scripts/jobs/run-stage.sh dws-build --no-wait
```

日期写法三种都认：`today` / `today-N` / `2026-11-25`（也认 `20261125`）。
**默认窗口是 `[yesterday, yesterday]`** —— 整条链路的目标时效是 T+1，
所以"跑今天的作业"默认指的是"处理昨天这一天的数据"。

### 渲染出来的东西长什么样

底座只有一份：`deploy/k8s/spark/spark-stage-job.yaml.tmpl`。每层的差异
（类名、参数、资源、要不要挂数据集卷）集中在 `run-stage.sh`
顶部的 `case "$STAGE"` 里。想知道"某个作业吃什么参数"，看那一处就够。
数仓那个卷不在这些差异里 —— **每个 stage 都要挂**（driver 在 pod spec 里，
executor 由模板的 `WAREHOUSE_ARGS` 加），因为表的 LOCATION 就是本机路径。

每个 stage 的 pod 里有两个 initContainer 先把东西取齐（都是**从对象存储取产物**，
与数仓无关），然后 driver 才起：

| initContainer | 取什么 | 从哪取 |
|---|---|---|
| `spark-dist` | Spark 发行包 `spark-3.5.9-bin-hadoop3-scala2.13.tgz` | `s3a://db-course/spark/` |
| `fetch-app-jar` | 作业 jar | `s3a://db-course/jars/db-course-spark-1.0.0.jar`（CI 上传） |

**为什么要从 S3 取 Spark 发行包**：executor 是 k8s 上现拉的 pod，
镜像里没有 Spark；把发行包放 S3、init 容器解到 `emptyDir`，
就不需要为每个作业维护一个几百 MB 的镜像。

> 这条路的代价要心里有数：**每个批作业 pod 都要重拉一遍 410 MB 的 Spark 发行包
> （约 66s/pod）**。作业越大，这个固定开销摊得越薄；只跑一天的窗口时它反而是大头。

## 5. 提交 Flink 实时作业

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
kubectl logs -n advisor-bbt -l app=flink-submit --tail=100
```

提交的目标是常驻的 session 集群（`flink-jobmanager` / `flink-taskmanager`），
作业名 `Track Event ETL Job`。查作业状态：

```bash
kubectl exec -n advisor-bbt deploy/flink-jobmanager -c jobmanager -- \
  curl -s http://localhost:8081/jobs/overview
```

> **这个作业依赖 `id-map` 和 `dim-to-hbase` 都已经跑过**：身份归一要查 HBase 的 `dim:id_map`，
> 富化要查 `dim:*`。表不存在时每条事件都走空查 —— **不报错**，只是 `user_id_mapped` 全空、
> 富化列都是 `null`。抽查一条事件有没有 `user_id_mapped` / `user_city`，是确认这条腿正常的最快办法。

## 6. Spark Thrift Server（单用户点查）

默认关闭，需要时打开：

```bash
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt \
  -f deploy/helm/db-course/profiles/infra.yaml \
  -f deploy/helm/db-course/profiles/app.yaml \
  --set app.sparkThrift.enabled=true
```

开了之后有两件事值得注意：

- **Prometheus 要抓 4040 端口的 `/metrics/prometheus`**，不是 10000。
  10000 说的是二进制 Thrift 协议，HTTP GET 抓不到 —— 抓错了不会报错，只会让面板空着。
- 首查要等 Spark 建会话，**第一次会慢**。
  `analytics-api` 对这条路径单独把超时放到 180s，前端的 axios 也一样 ——
  全局 30s 超时会把"本来能成功的慢查询"变成"超时错误"。

## 7. 数仓卷与对象存储

**数仓在 NFS 共享卷上**，不在对象存储里。它是 PVC `warehouse-nfs`，每个要碰数仓的 pod
都挂在同一个绝对路径：

| 项 | 值 |
|---|---|
| PVC / 挂载点 | `warehouse-nfs` → `/warehouse`（`values.yaml` 的 `storage.warehouse`） |
| 声明位置 | `deploy/k8s/warehouse-pvc.yaml`（chart 只引用，不创建）；PV 的 `reclaimPolicy` 手动改成 `Retain` |
| 数仓根 | `file:///warehouse`（`ConfigMap` 的 `warehouse-root`） |
| `ods` 表目录 | `file:///warehouse/ods/<表>`（外部分区表，LOCATION 在 DDL 里逐张写死） |
| `dwd`/`dws`/`ads` 表目录 | `file:///warehouse/hive-warehouse/<库>.db/<表>`（受管表，作业建表壳时按**库位置**推出来） |
| Hive 库目录 | `file:///warehouse/hive-warehouse/<库>.db`（四个库各一个） |

```bash
# 看卷挂上没有、里面有什么（随便挑一个挂了它的 pod）
kubectl exec -n advisor-bbt deploy/flink-taskmanager -c taskmanager -- ls /warehouse
```

> 卷没挂上**不会报错**：表还在、查询也返回，只是每张表都是空的（表 LOCATION 是本机路径，
> 没有网关可以兜底）。所以排查"表是空的"第一件事是确认挂载。

**对象存储只承担产物分发**：

| 项 | 值 |
|---|---|
| endpoint | `http://s3.bbt.sspu.edu.cn`（**只有 80 端口，443 不通**，所以不开 SSL） |
| bucket | `db-course` |
| jar 分发 | `s3a://db-course/jars/` |
| Spark 发行包 | `s3a://db-course/spark/` |
| Flink checkpoint / savepoint | `s3a://db-course/flink-checkpoint/`、`flink-savepoint/` |
| 凭据 | Secret `db-course-secrets` 的 `s3-access-key` / `s3-secret-key` |

非 AWS 网关必须开 path-style（`fs.s3a.path.style.access=true`）。列目录：

```bash
kubectl exec -n advisor-bbt <某个挂了 s3 的 pod> -- sh -c \
  'hadoop --config /tmp/conf fs -ls s3a://db-course/jars/'
```

## 8. 消息队列 topic

| topic | 分区 | RF | retention | 用途 |
|---|---|---|---|---|
| `track-raw` | 16 | 1 | 7 天 / 100 GB | 回放器落盘 → Flume 采集上来的原始埋点 |
| `track-clean` | 8 | 1 | 3 天 / 50 GB | Flink 清洗 + HBase 富化后的事件 |

两套入口，参数逐项一致：

- **集群**：chart 的 hook Job `db-course-kafka-topics-init`
  （`templates/hooks/kafka-topics-init.yaml`，`helm upgrade` 时随 post-upgrade 跑，
  `--if-not-exists` 让重复执行成为 no-op）。
- **本地 docker-compose**：`config/kafka-setup.sh`（那边 `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`，
  topic 必须手建）。

为什么必须显式建：不建的话 broker 的 auto-create 会用**默认 1 分区**把 topic 造出来，
Flume 照样发、Flink 照样 RUNNING，只是并行度被静默压到 1 —— 没有报错，只有吞吐不对。
hook 与 auto-create 抢跑过一次的 topic，`--if-not-exists` 不会修改已有分区数，
要补只能 `--alter`（分区数只能增不能减）：

```bash
kubectl exec -n advisor-bbt kafka-0 -- \
  kafka-topics --bootstrap-server localhost:9092 --alter --topic track-raw --partitions 16
kubectl exec -n advisor-bbt kafka-0 -- \
  kafka-topics --bootstrap-server localhost:9092 --describe --topic track-raw | head -1
```

## 9. 数据集

| 项 | 值 |
|---|---|
| PVC | `offline-dataset-nfs`（200Gi，RWX，`nfs-client`） |
| 挂载点 | `/data`（**只读**） |
| parquet | `/data/parquet/<table>` |
| 事件 CSV | `/data/events/dt=<date>/part-NN.csv.gz` |
| 对账清单 | `/data/manifest.json` |
| 数据字典 | `/data/{README,DATA_DICTIONARY,COLUMN_MAPPING}.md` |

数据集**不往数仓卷拷副本**：数据本来就在另一块只读 PVC 上，Spark 作业与回放器都直接只读挂它。

## 10. 镜像

全部在 `harbor.bbt.sspu.edu.cn/sspu/`：

| 镜像 | 说明 |
|---|---|
| `analytics-api` | 分析 API（Spring Boot） |
| `analytics-frontend` | 分析前端（nginx + Vue 构建产物） |
| `dataset-replayer` | 数据集回放器 |
| `flume:1.11.0` | 回放器的采集 sidecar（TAILDIR → Kafka）。按**版本** tag，不跟 `$CI_COMMIT_SHORT_SHA`；由 CI 的 `flume-image` job 从 `docker/flume/Dockerfile` 构建，87 MB 发行包在构建时从国内 Apache 镜像拉并校验 sha512 |
| `apache/spark:3.5.0` | 容器底座。Spark Thrift Server 真的就跑这个（3.5.0）；批作业 pod 只是拿它当底座，**跑起来的 Spark 是 3.5.9**（init 容器从 S3 解发行包，见上一节） |
| `flink-hadoop:1.13.6-p3` | Flink session 集群（chart 的 `image.flink` 只是个未使用的占位，真正生效的是 `deploy/k8s/flink/*.yaml` 里写死的这个 tag） |
| `apache/hive:3.1.3` | 建表 hook + 建存储目录 hook（数据目录建在数仓卷上；对象存储那边只建产物前缀，自带 hadoop-aws 所以能读写 s3a） |

镜像由 CI 推 master 直出（`package` stage），不需要本地构建。
