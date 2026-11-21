# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A teaching-oriented big data experiment system simulating a restaurant ad platform. Two independent subsystems:
- **System A (db-course-dining):** Food ordering platform (restaurants, menus, orders, user tracking). Produces behavior event logs.
- **System B (db-course-crowd):** Ad/crowd packet platform. Consumes System A's logs through a big data pipeline to compute targeted user segments.

The core educational goal: students compare **12 different storage/compute middleware** by switching backends via the `@StorageBackend` annotation + request headers, and observing performance differences.

Tech stack: Java 17 / Spring Boot 3.2 / MyBatis / Vue 3 / Vite / Spark 3.5 (Scala) / Flink 1.13.6 / Kafka / HBase / Neo4j / MongoDB / Redis / Hadoop / Hive / DolphinScheduler, deployed on Kubernetes (Rancher). Note: the root `pom.xml` `<flink.version>` and Helm `image.flink` still say 1.12.7; the Flink module overrides to 1.13.6, which is the real build/runtime version.

## Build & Run Commands

### Backend (Maven multi-module)
```bash
mvn clean compile -DskipTests              # Compile all modules
mvn clean package -DskipTests              # Build JARs
mvn test                                    # Run all tests (JUnit 5 + H2 in-memory)
cd db-course-dining && mvn spring-boot:run  # System A on port 8080
cd db-course-crowd && mvn spring-boot:run   # System B on port 8081
```

Backend selection is **request-scoped**, not profile-based:
- `X-Crowd-Backend: hbase|mysql`
- `X-Graph-Backend: neo4j|mysql-graph`
- `X-Ad-Backend: mongo|mysql-json`
- `X-Targeting-Backend: polyglot|mysql`
- `X-Student-Id: <id>` selects the per-student default from Redis (`storage:default:{id}:{dim}`)

There are no `application-{profile}.yml` files for backend switching. `@Profile` remains only in some stale Javadoc; do not add new profile-based wiring.

### Frontend
```bash
cd db-course-dining-frontend && npm install && npm run dev   # port 5173
cd db-course-crowd-frontend && npm install && npm run dev    # port 5174
```

### Infrastructure
```bash
cd config && docker-compose up -d           # Start all middleware locally
cd scripts/data-generator && npm install && node master-coordinator.js --profile lab  # Generate test data
mkdocs serve                                # Documentation site (source in docs/)
```

### Single Test
```bash
mvn test -pl db-course-crowd -Dtest=CrowdQueryIntegrationTest   # Run one test class
mvn test -pl db-course-dining -Dtest=OrderServiceTest#testCreate  # Run single test method
```

### JDK Version
use jdk21 for springboot apps: export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64
use jdk8 for bigdata apps: export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64

## Architecture

### Module Layout
```
db-course-common/          Shared entities, DTOs, utils, annotations, BackendRouter
db-course-dining/          System A: Dining Platform REST API
db-course-crowd/           System B: Crowd Packet Ad Platform REST API
db-course-my-data/         "My data" dashboard API
db-course-spark/           Spark batch jobs (Scala) — crowd compute, tag extraction
db-course-flink/           Flink streaming ETL jobs (Java) — Kafka→HDFS JSON text
db-course-neo4j/           Neo4j graph jobs (Java) — co-visit graph, N-degree expansion
db-course-dining-frontend/ Vue 3 frontend for System A
db-course-crowd-frontend/  Vue 3 frontend for System B
db-course-asset-gen/       Asset generation helper (not a Maven module)
config/                    Docker Compose + middleware init scripts (Hive DDL, HBase schemas, Kafka topics, etc.)
deploy/helm/               Helm chart (db-course) + deploy-infra.sh + onboard-student.sh — primary K8s deployment
deploy/k8s/                Residual K8s (cluster-level monitoring/, flink image build artifacts, hive-schema-init, nginx-strategy, student-rbac) — most manifests migrated to the Helm chart
scripts/data-generator/    Node.js synthetic data generator (Playwright + Markov chain user journeys)
docs/                      MkDocs documentation source
```

### Key Patterns

**Dual-system decoupling:** Systems A and B connect primarily through a log file (`/var/log/db-course/track/events.log`). System A writes track events via Logback; Flume picks them up and pushes to Kafka. In serving scenarios dining-api also calls crowd-api over HTTP (`CrowdHeaderPropagator` forwards `X-Student-Id` and backend headers), so the two systems are not strictly "log-only" coupled.

**@StorageBackend-based storage switching:** The crowd module defines service interfaces (`CrowdQueryService`, `GraphQueryService`, `AdCreativeReadService`) with multiple `@StorageBackend("...")` implementations:
- `service/hbase/CrowdQueryServiceHBaseImpl` vs `service/mysql/CrowdQueryServiceMysqlImpl`
- `service/neo4j/GraphQueryServiceNeo4jImpl` vs `service/mysql/GraphQueryServiceMysqlImpl`
- `service/mongo/AdCreativeReadServiceMongoImpl` vs `service/mysql/AdCreativeReadServiceMysqlImpl`

`BackendRouter` selects an implementation per request from `StorageContext`; `StorageBenchmarkInterceptor` reads headers, applies the per-student default from Redis, and records latency. Adding a backend means adding an implementation + annotation value, not an `application-{profile}.yml`.

**BenchmarkController:** `/api/benchmark/crowd-query` uses `ApplicationContext.getBeansOfType()` to discover all registered `CrowdQueryService` implementations and run the same query against each. `/api/benchmark/stress` drives the stress-test path.

**Standard Spring Boot layering:** `@RestController → Service interface → @Service impl → MyBatis Mapper`. Constructor injection via Lombok `@RequiredArgsConstructor`.

**Lambda architecture pipeline:**
- Real-time: Flume → Kafka (shared `track-raw`, 16 partitions) → Flink (exactly-once) → HDFS JSON text (`OnCheckpointRollingPolicy`)
- Batch: DolphinScheduler DAG (daily 02:00) → Spark (crowd compute + tag extraction) → HBase `Put` / Neo4j
- Serving: Spring Boot API reads from HBase/Neo4j/MongoDB

**All big data jobs are scheduled via DolphinScheduler:**
- URL: `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`
- Project: `db-course-<student-id>` for students; teacher/global project is `bigdata-mxk`
- API tokens are injected via environment/secret; **never commit tokens to this file**
- Batch layer jobs (Spark crowd compute, tag extraction, HBase Put, Neo4j graph build) and Flink streaming jobs are all managed through DolphinScheduler DAGs.

**Spark jobs are Scala** (`db-course-spark/src/main/scala/`), Flink and Neo4j jobs are Java. The data generator uses Node.js with Playwright for browser-automation-based user journey simulation.

### Spring Boot App Conventions
- Entities in `db-course-common` use Lombok (`@Data`, `@Builder`, `@NoArgsConstructor`, `@AllArgsConstructor`)
- Custom annotations: `@StorageBackend`, `@TrackEventLog`
- `StorageContext` holds the current backend/dimension/student info
- Micrometer metrics exposed at `/actuator/prometheus` with custom `CrowdMetrics` instrumentation

### Frontend Conventions
- Vue 3 Composition API with `<script setup>` syntax
- Pinia stores for state, Axios for API calls
- API modules in `src/api/` mirror backend controller endpoints
- Client-side tracking SDK at `src/sdk/dine-tracker.js`
- The dining frontend's Axios interceptor injects `X-Student-Id` when the student ID store is set (`src/api/request.js`)

## Kubernetes Deployment (Helm)

部署由单个 Helm chart 驱动 (`deploy/helm/db-course/`)。**标准教学部署采用"全公用架构"**：中间件与前后端共享于 namespace `bigdata-infra-mxk`；每位学生 onboarding 时在公用层内按 `<id>` 分配**命名隔离**的资源，**不创建 namespace、不部署独立中间件实例**。flink/spark 作业提交到公用 YARN（不部署 k8s 集群）。chart 另含一个**可选的多租户 tenant 层**（`profiles/tenant.yaml`：每学生独立 namespace `db-course-<id>` + 独立中间件），标准教学路径不启用。

- Teacher (shared infra, deploy/rebuild once into `bigdata-infra-mxk`):
  ```bash
  bash deploy/helm/deploy-infra.sh --rebuild     # 首次或灾备
  bash deploy/helm/deploy-infra.sh --status      # 查看公用层状态
  ```
  **注意**：`deploy-infra.sh` 使用 `profiles/infra.yaml`（`tenant: {}`），只部署 `infra.*`（DolphinScheduler/Kafka/HBase/ZooKeeper）。MySQL/Redis/Neo4j/MongoDB、dining-api/crowd-api/前端/nginx 不由该脚本渲染，需按 `docs/deployment/handbook.md` 的说明单独部署或确认集群中已存在。
- Student onboarding (全公用架构：在公用 `bigdata-infra-mxk` 内按 `<id>` 创建命名隔离资源 + DolphinScheduler 账号/项目；不创建 namespace、不部署中间件):
  ```bash
  bash deploy/helm/onboard-student.sh <student-id>          # init 命名资源 + DS 账号
  bash deploy/helm/onboard-student.sh <student-id> --status # 查看
  bash deploy/helm/onboard-student.sh <student-id> --uninstall
  ```
- Chart layout: `deploy/helm/db-course/{Chart.yaml,values.yaml,profiles/{infra,tenant}.yaml,templates/{_helpers.tpl,_monitoring.tpl,configmap,secrets,namespace,infra/*,tenant/*,networking/*,hooks/*}}`. `profiles/infra.yaml` enables `infra.*`（公用层，标准部署用）；`profiles/tenant.yaml` enables `tenant.*`（可选多租户层，标准教学不启用）。
- 命名约定（以 `scripts/dolphinscheduler-orchestrate.py` 的 getter 为准）：HDFS root `/db-course/<id>/`；Hive `<id>_{ods,dwd,dws,ads}`；Kafka **共享** `track-raw` / `track-clean`（消费组 `flink-track-etl-<id>`）；MySQL dining **共享** `db_course_dining`，crowd 按学生 `db_course_crowd_<id>`；HBase namespace `default`，表 `<id>_{packet,tag,als_rec}`；MongoDB 共享 `db_course_crowd`；Neo4j 为公用实例，当前只有全局 `:User{user_id}`，**无 per-student 隔离属性**；DS project `db-course-<id>`。
  > `onboard-student.sh` 目前还会创建一套按学生命名的资源（`db_course_dining_<id>`、`track-raw-<id>`、`crowd:<id>_*`、`db_<id>`），其中大部分未被实际作业使用；以 orchestrate 的 getter 为准。
- Connection addressing: 所有应用都在公用 `bigdata-infra-mxk`，同 ns 内可用短名；spark/flink driver 跑在公用 YARN (`10.100.1.114:8032`)，**必须用 FQDN**（DNS 后缀 `svc.sspu.local`，**非**默认 `cluster.local`）。公用服务 FQDN 如 `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local`。完整连接串 + spark-submit/flink-run 模板见 `docs/deployment/connection-strings.md`。
- Monitoring: Cluster-level Prometheus + Grafana (not self-deployed by the chart). All chart pods carry `prometheus.io/scrape`, `prometheus.io/port`, `prometheus.io/path` annotations for automatic discovery. Grafana dashboards / exporters live in `deploy/k8s/monitoring/` (kept as cluster-level, outside the chart).
- Kubeconfig files: `student.yaml`, `teacher.yaml` are local-only (gitignored), Rancher cluster at `bbt.sspu.edu.cn`.

### Shared Infrastructure (Namespace `bigdata-infra-mxk`)
- ResourceQuota: CPU request 64/limit 128, Memory request 256Gi/limit 512Gi, up to 60 pods, 25 PVCs, 2600Gi NFS + 500Gi JuiceFS storage.
- Shared services (FQDN): HDFS `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000`, YARN RM `10.100.1.114:8032`, Kafka `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092`, HBase ZK `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181`, DolphinScheduler API `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`.
- Container registry: `harbor.bbt.sspu.edu.cn/sspu/` (images like `dining-api:1.0.0`, `crowd-api:1.0.0`, etc.). spark/flink runtime images: `apache/spark:3.5.0`, `harbor.bbt.sspu.edu.cn/sspu/flink-hadoop:1.13.6`.

> Legacy raw YAML under `deploy/k8s/` (the old `instructor-deploy.sh`/`student-deploy.sh` with `NS=cdp-course`) has been removed — replaced by the Helm chart. `deploy/k8s/monitoring/`, build artifacts (`infra/Dockerfile.flink-hadoop`, `flink-entrypoint.sh`, `yarn-nm-dns-sync.sh`), `hive-schema-init.yaml`, `nginx-strategy/`, and `student/student-rbac.yaml` are retained (not covered by the chart).

## CI/CD (GitLab CI)

Pipeline defined in `.gitlab-ci.yml` with six stages: `build`, `package-base`, `integration-test`, `package`, `deploy`, `docs`.

1. **build** (auto on master + MR): `backend-build` (Maven package), `dining-frontend-build`, `crowd-frontend-build` (npm build). Also `backend-test` (runs unit tests, `allow_failure: true` so test gaps don't block imaging).
2. **package-base** / **integration-test**: base images and integration tests.
3. **package** (auto on master only): Builds Docker images from CI-specific Dockerfiles (`Dockerfile.ci.*`) that COPY pre-built artifacts, then pushes to `harbor.bbt.sspu.edu.cn/sspu/` with both `$CI_COMMIT_SHORT_SHA` and `latest` tags.
4. **deploy** (manual button on master): `kubectl set image` rolling update to `bigdata-infra-mxk` namespace.
5. **docs**: MkDocs build + GitLab Pages.

All images use China mirrors: Aliyun for Docker images, NJU for Maven, npmmirror for npm.

Required CI variables: `HARBOR_AUTH_BASE64` (base64 of `user:password`), `KUBE_CONFIG` (base64-encoded kubeconfig).

CI Dockerfiles (`Dockerfile.ci.*`) are lightweight — single-stage, just copy artifact into runtime image. Multi-stage Dockerfiles (`Dockerfile.*`) still exist for local `docker build` without CI.

> Secrets (Harbor/GitLab/DS tokens, DB passwords) must be injected via CI variables or Kubernetes Secrets. Do not commit them to Markdown or source files.
