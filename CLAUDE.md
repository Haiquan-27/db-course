# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A big data analytics platform: **用户行为分析平台**. It starts from a public
Kaggle dataset (365 days, 1.69 billion events) and drives it all the way to analytics dashboards —
采集 → 消息队列 → 流式 ETL → 数仓分层 → 服务化 → 可视化.

**The data is downloaded, not synthetic.** Dataset: [`jacksonxiu/dining-user-behavior`](https://www.kaggle.com/datasets/jacksonxiu/dining-user-behavior)
v1 (CC-BY-4.0), parked on a read-only NFS PVC (`offline-dataset-nfs`, mounted at `/data`).

Two legs converge on one ODS:

- **批腿 (authoritative, T+1)** — Spark loads the dataset into Hive `ods.*`, then `dwd.*` → `dws.*` → `ads.*`,
  then `ads.*` is written to MySQL for millisecond dashboard reads.
- **实时腿 (today's increment)** — a Node.js replayer reads the same dataset's event **and order** CSVs
  in `event_time` order → log files → Flume TAILDIR → Kafka `track-raw` → Flink (`TrackEventEtlJob`)
  with **HBase id-mapping** (`dim:id_map` backfills anonymous `user_id`, then dim tables enrich) →
  Parquet `ods.track_stream` + MySQL realtime tables + Redis counters.

There are **two query paths**: statistics *not* tied to a specific user are pre-aggregated by Spark
into MySQL (plus a Redis cache); queries about *one* user go through **Spark Thrift Server** against
Hive `dws`/`dwd` on demand. Overall freshness is T+1.

Storage base is **NFS** — the shared PVC `warehouse-nfs`, mounted at `/warehouse` in every pod that
touches the warehouse, addressed as `file:///warehouse/...`. Object storage (`s3a://db-course/`) now
carries **artifacts only**: the Spark distribution tarball, the CI-uploaded job jars, and Flink
checkpoints/savepoints. HBase is still the exception that runs single-process on its own local PVC.

Tech stack: Java 17 / Spring Boot 3.2 / MyBatis / Vue 3 + Vite + ECharts / Scala 2.13 / Spark 3.5.6 /
Flink 1.13.6 / Kafka / HBase / Hive / MySQL / Redis / Flume, deployed on Kubernetes (Rancher).

> **Flink is 1.13.6** — `db-course-flink/pom.xml` declares its own
> `<flink.version>1.13.6</flink.version>` and pins every Flink dependency explicitly, so the root
> pom's property is not what resolves (it used to say 1.12.7; the two now agree, but the module is
> still the authority). Runtime image: `harbor.bbt.sspu.edu.cn/sspu/flink-hadoop:1.13.6-p3`, in
> `deploy/k8s/flink/*.yaml`. The chart's `image.flink` value is unused — the job is submitted by
> those YAMLs, not by Helm.

> **The batch path runs Spark 3.5.9, not the pom's 3.5.6.** The pod base image is
> `apache/spark:3.5.0`; the actual distribution is unpacked from
> `s3a://db-course/spark/spark-3.5.9-bin-hadoop3-scala2.13.tgz` into an emptyDir at pod start
> (~410 MB, ~66 s per pod). Spark Thrift Server, by contrast, really runs 3.5.0.

## Build & Run Commands

### Backend (Maven multi-module)

```bash
mvn clean compile -DskipTests               # Compile all modules
mvn clean package -DskipTests               # Build JARs
mvn test                                     # Unit tests (JUnit 5 + H2 in-memory)
mvn test -pl db-course-analytics -Dtest=AdsMapperSqlTest            # one test class
cd db-course-analytics && mvn spring-boot:run                       # analytics API on :8081
```

> Tests run against H2, not the real middleware — they check SQL/mapping shape, not cluster wiring.

### Frontend

```bash
cd db-course-analytics-frontend && npm install && npm run dev   # port 5174
```

### Batch jobs (the seven Spark stages)

```bash
kubectl apply -f deploy/k8s/spark/spark-batch-common.yaml          # prereq: SA/RBAC, pod template, artifact-fetch conf
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1    # all seven, in dependency order
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-7 --dt-to today-1
bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run              # render only, don't submit
bash scripts/jobs/run-stage.sh dws-build --no-wait                 # submit and return
```

### Realtime job

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
```

### Infrastructure (local, single node)

```bash
cd config && docker-compose up -d
```

### Kubernetes deployment (Helm)

```bash
bash deploy/helm/deploy-infra.sh --all       # infra + app into advisor-bbt
bash deploy/helm/deploy-infra.sh --infra     # middleware only
bash deploy/helm/deploy-infra.sh             # status
```

### Docs

```bash
mkdocs serve        # source in docs/
mkdocs build --strict
```

### JDK Version

- **Spring Boot apps (`db-course-analytics`, `db-course-common`): JDK 17** — `pom.xml` sets
  `java.version=17` and both Dockerfiles use `eclipse-temurin:17`.
- **Big-data jobs (`db-course-spark`, `db-course-flink`): JDK 8** (Flink 1.13.6 predates Java 17).
- On this Mac: `export JAVA_HOME=/opt/zulu17.70.201-ca-jdk17.0.21.1-macosx_aarch64/Contents/Home`
  (or `/opt/zulu8.98.0.107-ca-jdk8.0.512-macosx_aarch64/Contents/Home`).

## Architecture

### Module Layout

```
db-course-common/              Shared DTOs, ApiResponse/PageResult, utils
db-course-analytics/           Analytics REST API (Spring Boot, :8081) — MySQL + Redis + Spark JDBC
db-course-spark/               Batch jobs (Scala) — ODS→DWD→DWS→ADS, device→user id map, HBase dim load, ADS→MySQL
db-course-flink/               Streaming ETL (Java) — Kafka→enrich→Parquet/MySQL/Redis
db-course-analytics-frontend/  Vue 3 frontend (Vite, :5174), 7 analytics pages
config/                        docker-compose + middleware init (hive-ddl.sql, flume-track.conf, hbase-create.txt, kafka-setup.sh)
deploy/helm/                   Helm chart (primary deploy path) + deploy-infra.sh
deploy/k8s/                    Spark job base (spark-stage-job.yaml.tmpl), Flink submit YAML, monitoring/, nginx-strategy
scripts/jobs/                  run-all.sh / run-stage.sh — the only batch entry points
scripts/dataset-replayer/      Node.js replayer (zero npm deps)
docs/                          MkDocs source
```

### Key Patterns

**Batch stage order is load-bearing.** `scripts/jobs/run-all.sh` runs seven stages:
`dataset-to-ods` → `id-map` → `dim-to-hbase` → `dwd-build` → `dws-build` → `ads-build` → `ads-to-mysql`.
Getting the order wrong **does not error** — it silently reads last run's partitions and produces
wrong numbers. `run-all.sh` hardcodes the order and fails fast.

**`id-map` and `dim-to-hbase` must both run before the Flink job.** The realtime enrichment does
HBase `Get`s; with no dim tables every enriched column is `null`, and with no `dim:id_map` the
anonymous `user_id` is never backfilled — the job still reports RUNNING either way. Symptoms:
`user_city` empty on every event / `user_id_mapped` always null and `identity_mapped` accumulator
stuck at 0.

**Two layers of DDL, byte-identical.** `config/hive-ddl.sql` and
`deploy/helm/db-course/files/hive/hive-ddl.sql` must stay identical (`guard-no-legacy-refs` diffs them).
Their LOCATIONs are spelled `hdfs:///warehouse/<layer>/<table>` as a **placeholder shape**: the
`hive-init` hook `sed`s that prefix to `db-course.warehouseRoot` (`file:///warehouse` on the cluster),
so one file serves both the local docker-compose HDFS stack and the cluster. Hive DDL is executed by
the **hive image**, not `spark-sql` — that image is the one carrying a Hive CLI, the metastore config
and the warehouse volume. (The old reason, Spark's distribution lacking `hadoop-aws`, no longer
binds: no table in the warehouse lives on object storage.)

**Credential injection pattern.** ConfigMaps carry `__S3_ACCESS_KEY__` / `__S3_SECRET_KEY__`
placeholders; the container's start command `sed`s them from Secret `db-course-secrets`. Never bake
real credentials into a template.

**Table creation is a Helm hook**, not a script — `helm upgrade` re-runs `db-course-storage-init`,
`-hive-init`, `-hbase-init`, `-mysql-init`, `-kafka-topics-init` (all `CREATE … IF NOT EXISTS` /
`--if-not-exists`, so re-running is harmless). The Kafka one matters: with no explicit creation the
broker's auto-create makes `track-raw` with **1 partition** instead of 16 — everything still runs,
just silently at parallelism 1.

**The flume sidecar image is `sspu/flume:1.11.0`, built by CI (`flume-image` job) from
`docker/flume/`.** The 87 MB tarball is not in the repo; the Dockerfile fetches it from a domestic
Apache mirror and verifies the published sha512.

**Spark job pods are generated, not hand-written.** `run-stage.sh` renders
`deploy/k8s/spark/spark-stage-job.yaml.tmpl`; per-stage differences (class, args, resources, whether
the dataset PVC is mounted) live in the `case "$STAGE"` block at the top of `run-stage.sh`. That is the
single place to look for "what args does this job take". The warehouse PVC is **not** one of those
differences — every stage mounts it (driver in the pod spec, executors via the Spark volumes API),
because a table LOCATION is a plain path on this machine (`file:///warehouse/...`).

**Standard Spring Boot layering:** `@RestController → Service → MyBatis Mapper`, constructor injection
via Lombok `@RequiredArgsConstructor`. Micrometer metrics at `/actuator/prometheus` (Prometheus
auto-discovery is annotation-driven; see `_monitoring.tpl`).

**SQL console guardrails are server-side.** The read-only console accepts `SELECT` only, requires
`库.表` qualified names restricted to `dws`/`dwd`/`ads`, appends `LIMIT` when missing, and rejects
writes/multi-statements/comments. Frontend validation can't stop `curl`, so it isn't the guard.

### Frontend Conventions

- Vue 3 Composition API with `<script setup>`, Pinia stores, Axios (`src/api/request.js`)
- Hash routing; 7 pages under `src/views/`: 总览 / 事件 / 漏斗 / 分布 / 排行榜 / 留存 / 点击热力
- Endpoints live under `/api/analytics` (plus `/api/health`)

## Data Conventions (easy to get wrong)

- **The dataset has no `login` event and no `order` event — both are derived in DWD**, not in ODS.
  `login` = one event per `(user_id, dt)` that had a session (`session_id` distinct), so
  `uv(login) ≡ dau`; `order` = one event per `dwd_order` row, `event_id = order:<order_id>`.
  Event analysis therefore has **12** event names (10 native + `login` + `order`).
  注册 = `users.register_time` in window; 支付 = `orders.pay_time` non-null.
- **`event_id` is not unique in the dataset.** ~0.3% of events are reported twice, and a few hundred
  per day are the *same* `event_id` on **two different devices/users** (different `user_id` and
  `device_id`, identical `event_time`). DWD's two-leg merge therefore dedups on
  **`(event_id, device_id)`** with a **total** order (`_prio, event_time, session_id, user_id`).
  Keying on `event_id` alone breaks two things: the arbitrariness of the tie means the *same input
  run twice* yields different output, and — because `__ev_dedup` is a lazy view read twice (once to
  derive `login`, once to write) — the two reads can pick different owners, silently reassigning a
  real user's event and breaking `uv(login) ≡ dau`.
- **~15% of events have no `user_id`.** `id-map` builds `dwd.dwd_id_map` (Hive) + `dim:id_map`
  (HBase) — per `device_id`, the window's **most recent** session with a non-empty `user_id`
  (global-latest: early events can borrow later login info; documented simplification). DWD uses
  `COALESCE(NULLIF(user_id,''), mapped)`; `is_anonymous` keeps the **raw** `user_id`, so backfilled
  rows are `user_id<>'' AND is_anonymous=true` (count them to audit the mapping).
- **ODS keeps the dataset's public column names** (`event_name` / `properties` / `item_id` /
  `page_name`). Renaming happens only in the replayer, which maps `event_name`→`event_type` for Flink.
- **Partitions are UTC; browsers are UTC+8.** Frontends take the window from the server instead of
  computing "yesterday" client-side.
- **UV is not summable across events** — one user can both log in and order.
- `ods.*` tables are EXTERNAL with `external.table.purge=false` (DROP leaves the files).
- ADS goes to the single MySQL database `db_course_analytics`.

## Kubernetes Deployment (Helm)

Single Helm chart (`deploy/helm/db-course/`) into **namespace `advisor-bbt`** (from
`.Release.Namespace` via `_helpers.tpl`). Everything — middleware and apps — shares one namespace, so
services address each other by short name: `mysql-svc`, `redis-svc`, `kafka-svc`,
`hbase-master-svc`, `hive-metastore-svc`, `analytics-api-svc`, `analytics-frontend-svc`,
`spark-thrift-svc`.

- Profiles: `profiles/infra.yaml` enables `infra.*` (kafka/hbase/zookeeper);
  `profiles/app.yaml` enables `app.*` (mysql/redis/hiveMetastore/analyticsApi/analyticsFrontend) and
  explicitly leaves `app.replayer` and `app.sparkThrift` **off**.
- External entry point: nginx ingress, host `test2.bbt.sspu.edu.cn` (`ingress.analyticsHost`).
- `deploy/k8s/` is residual, not covered by the chart: `spark/spark-batch-common.yaml`,
  `spark/spark-stage-job.yaml.tmpl`, `flink/flink-track-etl*.yaml`, `monitoring/`, `nginx-strategy/`,
  `infra/` (Flink image build), `student/student-rbac.yaml`, `warehouse-pvc.yaml` (the NFS volume
  the chart's `storage.warehouse.claim` points at — the chart references it but does not create it),
  `offline-dataset-pvc.yaml`, `dataset-kaggle-upload.yaml`.
- Prometheus/Grafana are cluster-level, not deployed by the chart. Chart pods carry
  `prometheus.io/scrape` / `port` / `path` annotations for auto-discovery.
- Kubeconfig files: `student.yaml`, `teacher.yaml` (gitignored).

## CI/CD (GitLab CI)

Remote: `git@git.bbt.sspu.edu.cn:jxy1/db-course.git`. Pipeline in `.gitlab-ci.yml`:

1. **build** — `backend-build` (Maven package, 3 attempts to survive Nexus cold-cache 404s),
   `backend-test` (unit tests, `allow_failure: true`), `replayer-test`, `analytics-frontend-build`
2. **package-base** — base images (`openresty-base-image`, `kaggle-uploader-image`)
3. **integration-test**
4. **package** — build images from `Dockerfile.ci.*` (artifact copy, single stage) and push to
   `harbor.bbt.sspu.edu.cn/sspu/` tagged `$CI_COMMIT_SHORT_SHA` + `latest`:
   `analytics-api`, `analytics-frontend`, `replayer-image`, and `upload-jars-to-s3` (job/flink jars → `s3://db-course/jars/`)
5. **audit** — `guard-no-legacy-refs`. **Read the warning below.**
6. **deploy** — manual on master: `deploy-chart-infra`, `deploy-chart-app`, plus
   `kubectl set image` for `analytics-api` / `analytics-frontend`
7. **docs** — `docs-test` (MR) and `pages` (master)

`audit` sits *after* `package` on purpose: images still build on master (push-to-deploy), but leftover
references block the manual deploy button — a half-migrated tree shouldn't reach the cluster.

Required CI variables: `HARBOR_USERNAME`, `HARBOR_PASSWORD`, `KUBE_CONFIG` (base64 kubeconfig).

### ⚠️ The legacy-reference guard

`guard-no-legacy-refs` greps the whole repo for a pattern listing the removed system's module
names, image names and identifier prefixes — the ordering platform, the crowd-packet platform, and the
graph/document databases that were dropped — and fails on any hit. The authoritative pattern is the
`pattern=` line in the `guard-no-legacy-refs` job of `.gitlab-ci.yml`; it is not repeated here on
purpose, because a copy of it would itself trip the guard. The only whitelist is
`docs/superpowers/**` (historical design archive — don't edit it); `.gitlab-ci.yml` is excluded because
it has to spell the strings out.

**The regex matches strings, not meanings.** Writing "图数据库已删除" is fine, but naming the removed
graph/document products is not — even inside a sentence saying they were removed. Since the pattern
lives in `.gitlab-ci.yml`, check by extracting it rather than retyping it:

```bash
pattern=$(sed -n "s/^ *pattern='\(.*\)'$/\1/p" .gitlab-ci.yml)
grep -rInE "$pattern" . \
  --exclude-dir=.git --exclude-dir=target --exclude-dir=node_modules \
  --exclude=.gitlab-ci.yml \
  | grep -v '^\./docs/superpowers/'
```

(Two commands, not one: with `docker/`, `deploy/` and `scripts/` recursive matches present, a
single pipeline also hits `sed`'s own argv.)
