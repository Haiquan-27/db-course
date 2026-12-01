# scripts/jobs —— 各层作业的触发入口

整个系统只有**三个**触发入口，别的都从这三个里派生。这不是分类癖：多一个入口就多一条
"配置在这里改了、那边没改"的路径，而这类漂移的症状通常出现在离配置很远的地方。

| 入口 | 触发什么 |
|---|---|
| `helm upgrade` | 建表/建库/建 HBase 命名空间（hook）、起常驻服务 |
| `run-stage.sh` / `run-all.sh` | Spark 批处理七层：dataset-to-ods → id-map → … → ads-to-mysql |
| `kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml` | 把 Flink 实时作业提交到 session 集群 |

---

## 1. Spark 批处理

```bash
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1   # 按依赖顺序全跑
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-7 --dt-to today-1
bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run             # 只看会写什么
bash scripts/jobs/run-stage.sh dws-build --no-wait                # 提交就走
```

前置：`kubectl apply -f deploy/k8s/warehouse-pvc.yaml`（数仓那块 NFS 卷 —— 全链路都按
`file:///warehouse` 这个**本机路径**找它，卷不在时作业不报错、只是每张表都空），再
`kubectl apply -f deploy/k8s/spark/spark-batch-common.yaml`（ServiceAccount/RBAC、
executor pod 模板、取产物用的 S3 连接配置、driver 包装脚本）。数仓那个 PVC 不在这里 ——
它在每个 stage 的 pod spec 里（driver 侧）与模板的 `WAREHOUSE_ARGS` 里（executor 侧）。

底座（pod spec 的 95%）只有一份：`deploy/k8s/spark/spark-stage-job.yaml.tmpl`。
每层的差异（类名、参数、资源、是否挂数据集卷）集中在
`run-stage.sh` 顶部的 `case "$STAGE"` 里 —— 想知道"某个作业吃什么参数"看那一处就够。

## 2. 建表（Hive / HBase / MySQL）

**没有对应的脚本**，这是有意的：建表由 Helm chart 的 hook 负责，且 `helm upgrade`
每次都会重跑（DDL 全是 `CREATE … IF NOT EXISTS`，重跑无害）。

| 对象 | hook |
|---|---|
| Hive `ods/dwd/dws/ads` 四库 + 各层表 | `templates/hooks/hive-init.yaml` |
| HBase `dim:user` / `dim:restaurant` / `dim:item` / `dim:id_map` | `templates/hooks/hbase-init.yaml` |
| MySQL `db_course_analytics`（ADS + 实时 + 维表） | `templates/hooks/mysql-init.yaml` |

Hive 侧用的是**同一份文件**：`deploy/helm/db-course/files/hive/hive-ddl.sql`（hook 里
`sed` 把 DDL 里的占位前缀 `hdfs:///warehouse` 换成 `db-course.warehouseRoot`，
集群上就是 `file:///warehouse`）。
HBase 侧的可读版本是 `config/hbase-create.txt`，hook 里的表名/列族必须与它一致
（表名从 `_helpers.tpl` 取，别手写）。`dwd/dws/ads` 的表壳不在这里，
由各自的 Spark 作业 `CREATE IF NOT EXISTS` 建（schema 跟着 SELECT 走，见 SparkSupport.ensureTable）。

想只重跑建表而不动其它资源：

```bash
kubectl delete job -n advisor-bbt -l 'helm.sh/hook' --ignore-not-found   # 让 hook 重跑
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt -f deploy/helm/db-course/profiles/infra.yaml
```

`config/hive-ddl.sql` 与 helm 的 `files/hive/hive-ddl.sql` 必须**逐字节一致**（CI 有
漂移检查）：前者给本地 docker-compose 用，后者给集群用。改一份就要改另一份。

> 为什么 DDL 由 hive 镜像执行而不是 spark-sql：hive 镜像才带 Hive CLI、metastore 配置，
> 也挂了数仓那个卷；DDL 里描述的是**本机路径**的表位置，让 Hive 自己去建最省事。
> （这条规矩最早的理由是"Spark 发行包没有 hadoop-aws，建 S3 外表会 ClassNotFound" ——
> 数仓搬到 NFS 之后这个前提没有了，为它注入 `/s3jars` 的那一套也一起删了。）

## 3. Flink 实时作业

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
kubectl logs -n advisor-bbt -l app=flink-submit --tail=100
```

提交的目标是常驻的 session 集群（`flink-jobmanager` / `flink-taskmanager`）。
**依赖 `id-map` 与 `dim-to-hbase` 都已经跑过**：作业里的 id-mapping 要查 HBase 的
`dim:id_map`（补回空 user_id）和 `dim:*`（维表盖章）。表不存在时每条事件都走空查
（不报错，只是所有富化列都是 null、匿名事件补不回来）。

---

## 依赖与顺序

两条腿都汇到 Hive，DWD 是汇合点：**批腿**读数据集 parquet 装出来的 `ods.events`，
**实时腿**读 Flink 从 Kafka 落下来的 `ods.track_stream`，DWD 按 `event_id` 去重后合并。

```
批腿 ── dataset-to-ods ──→ ods.* ──┬──→ id-map ──→ dwd.dwd_id_map + HBase dim:id_map（两腿共用的设备→人映射）
                                    └──→ dwd-build ──→ dwd.* ──→ dws-build ──→ dws.*
实时腿 ─ Flink ──────────→ ods.track_stream ─┘                 │
                                                                └─→ ads-build ──→ ads.* ──→ ads-to-mysql ──→ MySQL
         └─ dim-to-hbase ──→ HBase dim:* ──（Flink 的 id-mapping 查它；先跑）      │
                                                                                   └─ Spark Thrift Server 单用户点查
```

- `dataset-to-ods` 之后，`id-map` 与 `dim-to-hbase` 都必须在 Flink 作业之前：前者给
  匿名事件补 user_id，后者盖维表属性。`dwd-build` 也要读 `dwd.dwd_id_map`。
- `dwd-build` 之后全部串行依赖。
- 间隔一天以上重跑某层，要**从它往上把受影响的 dt 一起重跑** —— 只补 DWS 而不补
  DWD，DWS 会拿旧分区算出新结果，且没有任何报错。
