# Helm 多租户部署改造设计

- **日期**: 2026-06-24
- **状态**: 设计待评审
- **作者**: xmg333 + Claude
- **关联**: `deploy/k8s/*`（待替换）、`scripts/dolphinscheduler-orchestrate.py`（参考）

## 1. 背景与目标

本项目是教学型大数据实验系统（餐厅广告平台模拟），核心教学目标是**让学生学习数据开发与各类数据库的应用，通过庞大数据量体会不同存储/计算的局限与优势**。

当前部署形态为裸 YAML + bash 脚本（`deploy/k8s/` 下 40+ 文件），存在硬编码 namespace（96 处 `bigdata-infra-mxk`）、三处 namespace 不一致（`bigdata-infra-mxk` vs `cdp-course` vs `data1`）、HDFS 地址 IP/svc 混用、Neo4j 服务名 `graphdb-svc`/`neo4j-svc` 混用等问题，且不支持单集群多租户。

### 目标

1. 用 **Helm chart** 包装现有部署，替换裸 YAML，保持仓库干净
2. 支持**单集群多租户**：教师部署一套公用中间件，每个学生 onboard 出独立工作环境
3. **学生隔离维度**：不同 namespace、同一 HDFS 的不同目录、独立 DS 账号与 project
4. 学生**自己编写** spark/flink 任务，在 dolphinscheduler 上编排
5. 所有 Pod 加 Prometheus 监控 annotation
6. 更新文档：使用手册、系统架构、中间件连接串清单

### 非目标（明确排除）

- 不重新部署已运行的公用 YARN/HDFS/DolphinScheduler（它们已在 `bigdata-infra-mxk` 运行）
- chart **不包含** spark/flink 计算作业（学生自己写 + DS 编排）
- DolphinScheduler DAG 的多租户化（按学生生成 workflow）作为后续增强，非本次范围

## 2. 隔离模型

按"流量大 / 吃资源"原则划分两层：

### 公用层（部署 1 次，namespace `bigdata-infra-mxk`）

全租户共享，靠命名/目录隔离数据。

| 组件 | 隔离方式 |
|---|---|
| `hdfs` | HDFS 目录前缀 `/db-course/<id>/` |
| `yarn` | 共享资源队列 `root.default`（可后续按学生分队列） |
| `dolphinscheduler` | 每学生独立 **账号 + project** |
| `kafka` | topic 前缀 `track-raw-<id>` |
| `hbase` | 表名前缀 `crowd:<id>_tag` / `crowd:<id>_packet` |
| `zookeeper` | hbase + kafka 共用协调 |
| `prometheus`/`grafana` | cluster 级（已有，不每租户部署） |

### 学生层（每学生独立部署，namespace `db-course-<id>`）

每个学生一套最小可用规模实例，资源名靠 namespace 隔离（保持原 service 名）。

| 组件 | 说明 |
|---|---|
| `mysql` | 独立 database：`db_course_dining_<id>`、`db_course_crowd_<id>`、`hive_metastore_<id>` |
| `redis` | 独立实例 |
| `mongo` | 独立实例（独立 db） |
| `neo4j` | 独立实例（独立 db `<id>-graph`） |
| `hive-metastore` | 独立实例，warehouse 指向 `/db-course/<id>/hive-warehouse`，标准库名 `ods`/`dws`/`ads` |
| `flink` | JM×1 + TM×1，学生提交作业用 |
| `dining-api`（含 flume sidecar） | 独立业务实例，写自己的 mysql + track log → 公用 kafka |
| `dining-frontend` | 独立前端 |
| `crowd-api` | 独立实例，连公用 hbase + 自己的 mysql/neo4j/mongo + 公用 kafka |
| `crowd-frontend` | 独立前端 |
| `assets-server` | 独立静态资源 |

> **注**：`flume` 作为 `dining-api` 的 sidecar 容器（沿用现有 `dining-api-deploy.yaml` 模式），不再单独 Deployment。现有独立 `flume-deploy.yaml` 删除。

## 3. Chart 结构：单 chart + values profile

满足"单 chart + 子目录"偏好。两层共用一个 chart，靠 values profile 切换部署内容。

```
deploy/helm/db-course/
├── Chart.yaml                    # apiVersion: v2, name: db-course, version: 1.0.0
├── values.yaml                   # 默认值（全组件 enabled，最小规模）
├── profiles/
│   ├── infra.yaml                # 公用层：infra.* = true, tenant.* = false
│   └── tenant.yaml               # 学生层：infra.* = false, tenant.* = true
├── README.md
└── templates/
    ├── _helpers.tpl              # 命名派生函数（见 §4）
    ├── _monitoring.tpl           # prometheus annotation 片段
    ├── configmap.yaml            # db-course-config（按层渲染连接串）
    ├── secrets.yaml              # db-course-secrets
    ├── namespace.yaml            # 仅学生层创建 namespace
    ├── infra/                    # 公用层（profile infra.yaml 启用）
    │   ├── hdfs.yaml
    │   ├── yarn.yaml
    │   ├── dolphinscheduler.yaml
    │   ├── kafka.yaml
    │   ├── hbase.yaml
    │   └── zookeeper.yaml
    ├── tenant/                   # 学生层（profile tenant.yaml 启用）
    │   ├── mysql.yaml
    │   ├── redis.yaml
    │   ├── mongo.yaml
    │   ├── neo4j.yaml
    │   ├── hive-metastore.yaml
    │   ├── flink.yaml
    │   ├── dining-api.yaml       # 含 flume sidecar
    │   ├── dining-frontend.yaml
    │   ├── crowd-api.yaml
    │   ├── crowd-frontend.yaml
    │   └── assets-server.yaml
    ├── networking/
    │   └── ingress.yaml          # 公用入口 + 每学生 host 前缀
    └── hooks/
        ├── hbase-init.yaml       # post-install：公用 HBase 建表（仅学生层）
        ├── hdfs-init.yaml        # post-install：公用 HDFS 建目录（仅学生层）
        ├── hive-init.yaml        # post-install：学生 Hive 建 ods/dws/ads 库（仅学生层）
        ├── mysql-init.yaml       # post-install：学生 MySQL 建库（仅学生层）
        └── neo4j-init.yaml       # post-install：学生 Neo4j 建 db（仅学生层）
```

每个模板用 `{{- if .Values.<group>.<component>.enabled }}` 包裹，profile 文件控制开关。`templates/infra/*` 默认 `infra.*` 为 true；`templates/tenant/*` 默认 `tenant.*` 为 true。

### 部署命令

```bash
# 公用层（教师，执行一次）
./deploy-infra.sh
#   等价: helm upgrade -i db-course-infra ./deploy/helm/db-course \
#          -n bigdata-infra-mxk -f deploy/helm/db-course/profiles/infra.yaml

# 学生层（每个学生）
./onboard-student.sh t01
#   等价: helm upgrade -i db-course-t01 ./deploy/helm/db-course \
#          -n db-course-t01 -f deploy/helm/db-course/profiles/tenant.yaml \
#          --set tenant.id=t01
#   + DS API 调用 + 命名资源初始化
```

## 4. 命名派生规则（`_helpers.tpl`）

**核心简化**：K8s 资源名保持原样（`mysql-svc`、`dining-api`、`hive-metastore-svc`…），靠 namespace 天然隔离，模板改动最小——现有 YAML 的 `namespace: bigdata-infra-mxk` 统一改成 `namespace: {{ .Release.Namespace }}`。

派生函数定义：

```go
{{/* namespace: db-course-<tenant.id>（学生层）或 bigdata-infra-mxk（公用层） */}}
{{- define "db-course.namespace" -}}
{{- if .Values.tenant.id }}db-course-{{ .Values.tenant.id }}{{- else }}{{ .Release.Namespace }}{{- end -}}
{{- end -}}

{{/* HDFS 根 */}}
{{- define "db-course.hdfsRoot" -}}/db-course/{{ .Values.tenant.id }}{{- end -}}

{{/* MySQL 库 */}}
{{- define "db-course.mysqlDbDining" -}}db_course_dining_{{ .Values.tenant.id }}{{- end -}}
{{- define "db-course.mysqlDbCrowd" -}}db_course_crowd_{{ .Values.tenant.id }}{{- end -}}
{{- define "db-course.mysqlDbHive" -}}hive_metastore_{{ .Values.tenant.id }}{{- end -}}

{{/* Kafka topic */}}
{{- define "db-course.kafkaTopic" -}}track-raw-{{ .Values.tenant.id }}{{- end -}}

{{/* HBase 表 */}}
{{- define "db-course.hbaseTableTag" -}}crowd:{{ .Values.tenant.id }}_tag{{- end -}}
{{- define "db-course.hbaseTablePacket" -}}crowd:{{ .Values.tenant.id }}_packet{{- end -}}

{{/* Neo4j db */}}
{{- define "db-course.neo4jDb" -}}{{ .Values.tenant.id }}-graph{{- end -}}

{{/* 公用 FQDN 构造: <svc>.<infraNs>.svc.<clusterDomain> */}}
{{- define "db-course.fqdn" -}}{{ .svc }}.{{ .Values.infraNamespace }}.svc.{{ .Values.clusterDomain }}{{- end -}}

{{/* 学生 FQDN 构造（spark on yarn 用）: <svc>.db-course-<id>.svc.<domain> */}}
{{- define "db-course.tenantFqdn" -}}{{ .svc }}.db-course-{{ .Values.tenant.id }}.svc.{{ .Values.clusterDomain }}{{- end -}}
```

### 派生映射总表

| 派生项 | 规则 | 示例（id=t01） |
|---|---|---|
| namespace | `db-course-<id>` | `db-course-t01` |
| helm release | `db-course-<id>` | `db-course-t01` |
| HDFS 根 | `/db-course/<id>/` | `/db-course/t01/` |
| HDFS 子目录 | `{root}/{warehouse,hive-warehouse,jars,flink-checkpoint}` | `/db-course/t01/jars` |
| MySQL 库 | `db_course_dining_<id>` / `db_course_crowd_<id>` / `hive_metastore_<id>` | `db_course_dining_t01` |
| Kafka topic | `track-raw-<id>` | `track-raw-t01` |
| HBase 表 | `crowd:<id>_tag` / `crowd:<id>_packet` | `crowd:t01_tag` |
| Neo4j db | `<id>-graph` | `t01-graph` |
| DS project | `db-course-<id>` | `db-course-t01` |
| Ingress host | `<id>-<service>.<baseDomain>` | `t01-dine.cdp.bbt.sspu.edu.cn` |

## 5. 连接逻辑与连接串清单

### 原则

- **学生 ns 内的应用 pod**（dining-api/crowd-api/hive-metastore/flink 等）：访问同 ns 中间件用**短名**，访问公用层用 **FQDN**
- **spark/flink driver 运行在公用 YARN**（10.100.1.114，不在任何租户 ns）：连**一切**服务必须用 **FQDN**（含学生 ns 中间件），因 yarn 容器无同 ns DNS 优势
- Neo4j 服务名统一为 `neo4j-svc`（修复现有 `graphdb-svc`/`neo4j-svc` 不一致；configmap 渲染 `neo4j-svc`，crowd-api 经 configmap 注入，无需改 crowd-api 镜像）

### 公用层连接串（学生 ns 访问需 FQDN）

| 组件 | 连接串 | 用途 |
|---|---|---|
| HDFS NameNode | `hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000` | spark `spark.hadoop.fs.defaultFS` |
| YARN ResourceManager | `10.100.1.114:8032` | spark `spark.hadoop.yarn.resourcemanager.address` |
| Kafka | `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` | flume sink / spark kafka source |
| HBase ZK | `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181`（znode `/hbase`） | crowd-api / spark hbase |
| DolphinScheduler API | `http://dolphinscheduler-svc.bigdata-infra-mxk.svc.sspu.local`（token 见 secrets） | onboarding 调用 |

### 学生层连接串

| 组件 | 应用 pod（同 ns 短名） | spark on yarn（FQDN） |
|---|---|---|
| MySQL | `mysql-svc:3306` | `mysql-svc.db-course-<id>.svc.sspu.local:3306` |
| Redis | `redis-svc:6379` | `redis-svc.db-course-<id>.svc.sspu.local:6379` |
| MongoDB | `mongodb-svc:27017` | `mongodb-svc.db-course-<id>.svc.sspu.local:27017` |
| Neo4j | `bolt://neo4j-svc:7687` | `bolt://neo4j-svc.db-course-<id>.svc.sspu.local:7687` |
| Hive Metastore | `thrift://hive-metastore-svc:9083` | `thrift://hive-metastore-svc.db-course-<id>.svc.sspu.local:9083` |
| Flink JobManager | `flink-jobmanager:8081` | `flink-jobmanager.db-course-<id>.svc.sspu.local:8081` |
| dining-api | `dining-api-svc:8080` | — |
| crowd-api | `crowd-api-svc:8081` | — |

### `db-course-config` ConfigMap 渲染（学生层）

```yaml
data:
  mysql-host: "mysql-svc"
  mysql-port: "3306"
  mysql-database-dining: "db_course_dining_{{ .Values.tenant.id }}"
  mysql-database-crowd: "db_course_crowd_{{ .Values.tenant.id }}"
  redis-host: "redis-svc"
  redis-port: "6379"
  kafka-bootstrap: "{{ .Values.kafka.bootstrap }}"               # 公用 kafka FQDN
  hbase-zk-quorum: "{{ .Values.hbase.zkQuorum }}"               # 公用 zk FQDN
  neo4j-uri: "bolt://neo4j-svc:7687"                            # 同 ns
  mongodb-uri: "mongodb://mongodb-svc:27017"
  hdfs-defaultfs: "hdfs://{{ .Values.hdfs.nnHost }}:9000"        # 公用 HDFS FQDN
  yarn-rm-address: "{{ .Values.yarn.rmAddress }}"               # 公用 yarn
  spring-profiles-active: "hbase"
  flume-agent-name: "a1"
  flume-kafka-topic: "track-raw-{{ .Values.tenant.id }}"         # 学生 topic
```

## 6. values.yaml 结构

```yaml
# ===== 全局 =====
tenant:
  id: ""                          # 空=公用层部署；非空=学生层部署
infraNamespace: bigdata-infra-mxk # 公用层所在 ns
clusterDomain: sspu.local         # FQDN 后缀（实际 <svc>.<ns>.svc.<clusterDomain>）

# ===== 公用层地址（学生层引用）=====
hdfs:
  nnHost: hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local
  nnPort: 9000
yarn:
  rmAddress: 10.100.1.114:8032
kafka:
  bootstrap: kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092
hbase:
  zkQuorum: zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181
  znodeParent: /hbase
dolphinscheduler:
  url: http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler
  apiTokenSecretRef: dolphinscheduler-token      # k8s Secret 名, token 从此注入, 不进 values/git
  projectNamePrefix: db-course

# ===== 镜像 =====
image:
  registry: harbor.bbt.sspu.edu.cn/sspu
  pullPolicy: Always
  tag: latest
  diningApi: dining-api
  crowdApi: crowd-api
  diningFrontend: dining-frontend
  crowdFrontend: crowd-frontend
  dataGenerator: data-generator
  spark: apache/spark:3.5.0           # DS worker 提交用
  flink: harbor.bbt.sspu.edu.cn/sspu/flink-hadoop:1.12.7

# ===== 公用层组件（profiles/infra.yaml 全 true）=====
infra:
  hdfs:        {enabled: false}       # 公用已运行，默认不部署（保留模板作灾备/重建）
  yarn:        {enabled: false}
  dolphinscheduler: {enabled: false}
  kafka:       {enabled: false, brokers: 1}
  hbase:       {enabled: false}
  zookeeper:   {enabled: false}

# ===== 学生层组件（profiles/tenant.yaml 全 true，最小规模）=====
tenant:
  mysql:   {enabled: false, replicas: 1, storage: 10Gi,  resources: {req: {cpu: 250m, mem: 512Mi}}}
  redis:   {enabled: false, replicas: 1, resources: {req: {cpu: 100m, mem: 128Mi}}}
  mongo:   {enabled: false, replicas: 1, storage: 10Gi,  resources: {req: {cpu: 250m, mem: 512Mi}}}
  neo4j:   {enabled: false, replicas: 1, storage: 10Gi,  resources: {req: {cpu: 500m, mem: 1Gi}}}
  hiveMetastore: {enabled: false, replicas: 1, resources: {req: {cpu: 250m, mem: 512Mi}}}
  flink:   {enabled: false, jm: 1, tm: 1, resources: {jm: {mem: 1024Mi}, tm: {mem: 2048Mi}}}
  diningApi:      {enabled: false, replicas: 1, resources: {req: {cpu: 500m, mem: 512Mi}}}
  diningFrontend: {enabled: false, replicas: 1}
  crowdApi:       {enabled: false, replicas: 1, resources: {req: {cpu: 500m, mem: 512Mi}}}
  crowdFrontend:  {enabled: false, replicas: 1}
  assetsServer:   {enabled: false, replicas: 1}
  dataGenerator:  {enabled: false}    # Job，手动触发，不常驻

# ===== 监控 =====
monitoring:
  annotations: true                  # 所有 pod 注入 prometheus.io/* annotation
  exporters:                         # 可选 exporter（最小规模下默认关）
    mysql: {enabled: false}
    redis: {enabled: false}
    jmx:   {enabled: false}

# ===== Ingress =====
ingress:
  enabled: true
  className: nginx
  baseDomain: cdp.bbt.sspu.edu.cn    # 学生 host: <id>-<svc>.<baseDomain>
  tlsSecret: ""

# ===== 存储 =====
storage:
  storageClass: nfs-client
```

### `profiles/infra.yaml`

```yaml
# 公用层：重新启用公用组件（若需重建集群）；否则保持 false 跳过部署
infra:
  hdfs: {enabled: true}
  yarn: {enabled: true}
  dolphinscheduler: {enabled: true}
  kafka: {enabled: true, brokers: 1}
  hbase: {enabled: true}
  zookeeper: {enabled: true}
tenant: {}   # 全 false
```

> 说明：公用组件已在 `bigdata-infra-mxk` 运行。`profiles/infra.yaml` 的 `enabled: true` 仅用于**首次部署或灾备重建**。常规情况下教师不需重跑公用层。

### `profiles/tenant.yaml`

```yaml
# 学生层：启用全部租户组件
tenant:
  mysql: {enabled: true}
  redis: {enabled: true}
  mongo: {enabled: true}
  neo4j: {enabled: true}
  hiveMetastore: {enabled: true}
  flink: {enabled: true}
  diningApi: {enabled: true}
  diningFrontend: {enabled: true}
  crowdApi: {enabled: true}
  crowdFrontend: {enabled: true}
  assetsServer: {enabled: true}
  dataGenerator: {enabled: false}    # 按需手动触发
infra: {}   # 全 false
```

## 7. Spark/Flink 作业提交（参考 `dolphinscheduler-orchestrate.py`）

chart **不部署** compute 作业，但需保证学生能提交。提交模式沿用 orchestrate.py 的 YARN 模式：

```bash
# Spark（DS worker 或学生机器执行）
spark-submit --master yarn --deploy-mode cluster \
  --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032 \
  --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000 \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore-svc.db-course-<id>.svc.sspu.local:9083 \
  --conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local \
  --conf spark.hadoop.zookeeper.znode.parent=/hbase \
  --conf spark.sql.warehouse.dir=hdfs://hdfs-namenode-svc...:9000/db-course/<id>/hive-warehouse \
  --class com.<student>.<Job> \
  hdfs://hdfs-namenode-svc...:9000/db-course/<id>/jars/<student>-spark.jar \
  --mysql-url "jdbc:mysql://mysql-svc.db-course-<id>.svc.sspu.local:3306/db_course_dining_<id>" \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-<id>
```

关键点：
- `--master yarn --deploy-mode cluster`，driver/executors 跑在公用 yarn（10.100.1.114）
- 地址全用 `--conf spark.hadoop.*` 传入，**无需挂载 hadoop 配置文件/库**（沿用 orchestrate.py `spark_yarn_base`）
- 因 driver 在公用 yarn，连学生 ns 服务必须 FQDN
- jar 存放 `/db-course/<id>/jars/`（学生上传，或 onboarding hook 从 CI artifacts 拉取）

文档（使用手册）将给出完整的 spark-submit / flink-run 模板，学生填入自己的 class 名。

## 8. 初始化 hooks（`templates/hooks/`）

仅学生层（`tenant.id` 非空时）执行，`helm.sh/hook: post-install,post-upgrade`，按 `hook-weight` 排序。每个 hook 是一个 Job，连公用层（FQDN）执行初始化：

| Hook | weight | 动作 | 连接 |
|---|---|---|---|
| `hdfs-init` | 1 | `hdfs dfs -mkdir -p /db-course/<id>/{warehouse,hive-warehouse,jars,flink-checkpoint}` + chmod | 公用 hdfs-namenode（`kubectl exec` 或 webhdfs） |
| `hbase-init` | 2 | `create 'crowd:<id>_tag','cf'`、`create 'crowd:<id>_packet','cf'` | 公用 hbase-master（FQDN exec） |
| `mysql-init` | 3 | `CREATE DATABASE db_course_dining_<id>...`、`db_course_crowd_<id>`、`hive_metastore_<id>` | 学生 mysql-svc |
| `hive-init` | 4 | spark-sql 建 `ods`/`dws`/`ads` 库（LOCATION 指向 `/db-course/<id>/hive-warehouse`）+ seed 维度表 | 学生 hive-metastore + 公用 hdfs |
| `neo4j-init` | 5 | `CREATE DATABASE <id>-graph IF NOT EXISTS` | 学生 neo4j-svc |

> `dataGenerator`（灌数据）不作为自动 hook，由学生/教师按需 `helm trigger` 或 `kubectl create job` 手动触发，避免每次 upgrade 都重灌。

## 9. 监控 annotation

`_monitoring.tpl` 定义可复用片段，注入到每个 Deployment/StatefulSet 的 `template.metadata.annotations`：

```yaml
{{- define "db-course.metrics" -}}
prometheus.io/scrape: "true"
prometheus.io/port: "{{ .port }}"
prometheus.io/path: "{{ .path | default "/metrics" }}"
{{- end -}}
```

各组件端口/路径：

| 组件 | port | path |
|---|---|---|
| dining-api / crowd-api | 8080 / 8081 | /actuator/prometheus |
| mysql/redis/mongo/neo4j | exporter 端口（可选 exporter） | /metrics |
| flink | 9999 (TaskManager) | /metrics |
| hbase/hdfs/yarn/kafka（公用） | jmx exporter | /metrics |

公用的 cluster 级 Prometheus 自动发现（annotation-based scrape），无需每租户部署 prometheus/grafana。exporter 在最小规模下默认关闭（`monitoring.exporters.*.enabled: false`），学生可按需开启以观察单库性能。

## 10. 脚本

### `deploy/helm/deploy-infra.sh`（教师，部署/重建公用层）

```bash
#!/bin/bash
# 用法: ./deploy-infra.sh [--rebuild]
#   无参: 校验公用层是否已就绪（只读检查）
#   --rebuild: helm install 公用层（首次或灾备）
set -euo pipefail
CHART_DIR="$(dirname "$0")/db-course"
NS="bigdata-infra-mxk"
if [[ "${1:-}" == "--rebuild" ]]; then
  helm upgrade -i db-course-infra "$CHART_DIR" -n "$NS" \
    -f "$CHART_DIR/profiles/infra.yaml" --create-namespace
else
  echo "Checking shared infra in $NS ..."
  kubectl -n "$NS" get sts,deploy -l tier=shared
fi
```

### `deploy/helm/onboard-student.sh`（每学生 onboarding）

```bash
#!/bin/bash
# 用法: ./onboard-student.sh <student-id> [--uninstall|--status]
set -euo pipefail
ID="${1:?Usage: onboard-student.sh <student-id>}"
CHART_DIR="$(dirname "$0")/db-course"
NS="db-course-${ID}"
case "${2:-deploy}" in
  --uninstall)
    helm uninstall "db-course-${ID}" -n "$NS"
    # 可选: 清理 HDFS 目录 / HBase 表 / DS project（提示后执行）
    ;;
  --status)
    helm status "db-course-${ID}" -n "$NS"
    kubectl -n "$NS" get pods
    ;;
  deploy)
    helm upgrade -i "db-course-${ID}" "$CHART_DIR" -n "$NS" \
      --create-namespace \
      -f "$CHART_DIR/profiles/tenant.yaml" \
      --set tenant.id="${ID}"
    # Helm hooks 自动完成 HDFS/HBase/MySQL/Hive/Neo4j 初始化
    # 额外: 调 DolphinScheduler API 建学生账号 + project
    python3 scripts/ds-onboard-student.py "${ID}"
    echo "Student ${ID} onboarded. Namespace: ${NS}"
    echo "DS project: db-course-${ID}"
    ;;
esac
```

### `scripts/ds-onboard-student.py`（新增，DS API）

参考 `dolphinscheduler-orchestrate.py` 的 API 封装，新增函数：
- `create_user(id)`：创建 DS 用户（用户名 `student-<id>`，随机密码，打印返回）
- `create_project(id, user)`：创建 project `db-course-<id>` 并授权给该用户
- `grant_project(id)`：授予该 project 所需权限

DS API token / URL 从 chart secrets 或环境变量读取（不硬编码）。

### 删除清单

`deploy/k8s/` 下被 chart 覆盖的文件**全部删除**，仓库只保留 `deploy/helm/` + 两脚本：

```
删除:
  deploy/k8s/configmap.yaml              → 并入 templates/configmap.yaml
  deploy/k8s/secrets.yaml                → 并入 templates/secrets.yaml
  deploy/k8s/namespace.yaml              → 并入 templates/namespace.yaml
  deploy/k8s/infra/{hdfs,yarn,dolphinscheduler,kafka,hbase,zookeeper}-*.yaml
                                          → 并入 templates/infra/
  deploy/k8s/infra/{mysql,redis,mongo,neo4j,hive-metastore,flink,flume}-*.yaml
                                          → 并入 templates/tenant/（flume 删除，用 sidecar）
  deploy/k8s/app/*.yaml                  → 并入 templates/tenant/
  deploy/k8s/data-generator-job.yaml
  deploy/k8s/data-inject-job.yaml        → 并入 templates/tenant/（dataGenerator）
  deploy/k8s/nginx-strategy/             → 评估保留（公用入口层）或并入 networking/
  deploy/k8s/ingress/ingress.yaml        → 并入 templates/networking/
  deploy/k8s/monitoring/                 → 公用，保留（cluster 级 prometheus/grafana 不动）
  deploy/k8s/instructor-deploy.sh        → 被 deploy-infra.sh 替换
  deploy/k8s/student-deploy.sh           → 被 onboard-student.sh 替换
  deploy/k8s/student/student-rbac.yaml   → 学生 ns RBAC 并入 templates/tenant/
  deploy/k8s/student/student-deploy-example.yaml → 删除（过时示例）
保留:
  deploy/k8s/infra/{hdfs,yarn,...} 仅作公用层重建模板参考（已在 chart 内有副本，可删）
```

最终 `deploy/k8s/` 目录（**除 `monitoring/` 外**）整体删除，全部迁入 `deploy/helm/`。`monitoring/`（cluster 级 Prometheus/Grafana + exporters）保持原位独立维护，**不在本次 chart 范围内**——文档中注明它与 chart 的关系（chart 通过 annotation 被其发现，但不部署它）。

## 11. 文档 deliverable（`docs/`）

MkDocs 站点（`docs/`）新增/更新：

1. **`docs/deployment/handbook.md` — 项目使用手册**
   - 教师：环境前提、`deploy-infra.sh --rebuild`、验证公用层
   - 学生：`onboard-student.sh <id>`、登录 DS、查看分配的 namespace/库名/topic/表/目录
   - 学生开发流程：编写 spark/flink → 打包上传 jar 到 `/db-course/<id>/jars/` → 在 DS project 编排 → 提交 yarn → 查看结果
   - 故障排查（连接失败、ns 不存在、DS 鉴权）

2. **`docs/architecture/overview.md` — 系统架构**
   - 公用层 / 学生层拓扑图（Mermaid）
   - 数据流：data-generator → dining-api → mysql + track-log → flume(sidecar) → kafka(公用,topic) → flink/spark(yarn) → hdfs(目录)/hive/hbase(表)/mysql/neo4j
   - 多租户隔离边界图（哪些共享、哪些隔离）

3. **`docs/deployment/connection-strings.md` — 中间件连接串清单**
   - §5 的连接串表（公用 FQDN + 学生短名/FQDN）
   - 各组件完整连接示例（JDBC / bolt / thrift / kafka bootstrap）
   - spark-submit / flink-run 完整模板（含所有 `--conf`）

4. **更新 `docs/index.md`** — 链接到上述新文档，更新部署章节（移除裸 yaml 说明，指向 helm）

`mkdocs.yml` 的 nav 同步加入新页面。

## 12. 风险与开放问题

| # | 风险/问题 | 处理 |
|---|---|---|
| 1 | 公用 HBase 表无限增长（每学生 2 表 × N 学生） | 教学规模可控；文档建议 onboarding `--uninstall` 时清理表 |
| 2 | Kafka topic 多学生共享单 broker 性能 | 教学小流量可接受；最小规模 broker=1，必要时扩 |
| 3 | spark on yarn 连学生 mysql 需 FQDN + 跨 ns DNS | 集群 DNS 后缀 `svc.sspu.local`（非默认 cluster.local），已在 strategy-nginx 验证可用 |
| 4 | DS API token 硬编码风险 | 移至 chart secrets 或 k8s Secret，不进 values 默认值 |
| 5 | 学生 jar 上传机制（CI artifacts vs 手动） | 默认手动 `kubectl cp` + `hdfs dfs -put`；文档给示例；可选 onboarding hook 从 CI 拉 |
| 6 | Neo4j 改名 graphdb→neo4j 影响 | configmap 渲染统一 `neo4j-svc`，crowd-api 经 configmap 注入，无需改镜像；旧 `graphdb-svc` 在迁移期可保留 alias |
| 7 | 公用层重建会中断所有学生 | `deploy-infra.sh --rebuild` 明确警告；常规不重跑 |

## 13. 验收标准

- [ ] `deploy/helm/db-course/` chart 可通过 `helm lint`
- [ ] `deploy-infra.sh` 能（重建）部署公用层到 `bigdata-infra-mxk`
- [ ] `onboard-student.sh t01` 能部署学生层到 `db-course-t01`，hooks 完成所有命名资源初始化
- [ ] 所有 Pod 含 `prometheus.io/scrape` annotation，被 cluster Prometheus 发现
- [ ] 学生层应用（dining-api/crowd-api）能连公用 hbase/kafka/hdfs（FQDN）+ 自己的 mysql/redis/neo4j/mongo
- [ ] `scripts/ds-onboard-student.py` 能创建学生 DS 账号 + project
- [ ] `deploy/k8s/` 旧裸 yaml 清理完毕，仓库干净
- [ ] 文档（使用手册/架构/连接串）完成且 mkdocs 构建通过
- [ ] spark-submit 模板经实测能在公用 yarn 上跑通（连学生 hive/hbase/mysql）
