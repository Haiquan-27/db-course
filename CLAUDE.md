# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A teaching-oriented big data experiment system simulating a restaurant ad platform. Two independent subsystems:
- **System A (db-course-dining):** Food ordering platform (restaurants, menus, orders, user tracking). Produces behavior event logs.
- **System B (db-course-crowd):** Ad/crowd packet platform. Consumes System A's logs through a big data pipeline to compute targeted user segments.

The core educational goal: students compare **12 different storage/compute middleware** by switching backends via Spring `@Profile` and observing performance differences.

Tech stack: Java 17 / Spring Boot 3.2 / MyBatis / Vue 3 / Vite / Spark 3.5 (Scala) / Flink 1.18 / Kafka / HBase / Neo4j / MongoDB / Redis / Hadoop / Hive / DolphinScheduler, deployed on Kubernetes (Rancher).

## Build & Run Commands

### Backend (Maven multi-module)
```bash
mvn clean compile -DskipTests              # Compile all modules
mvn clean package -DskipTests              # Build JARs
mvn test                                    # Run all tests (JUnit 5 + H2 in-memory)
cd db-course-dining && mvn spring-boot:run  # System A on port 8080
cd db-course-crowd && mvn spring-boot:run -Dspring.profiles.active=hbase  # System B on port 8081
```
Crowd API profiles: `hbase`, `mysql`, `neo4j`, `mysql-graph`, `mongo`, `mysql-json`. Multiple profiles can be active simultaneously for benchmarking (e.g., `hbase,mysql`).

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
db-course-common/          Shared entities, DTOs, utils, annotations (used by both APIs)
db-course-dining/          System A: Dining Platform REST API
db-course-crowd/           System B: Crowd Packet Ad Platform REST API
db-course-spark/           Spark batch jobs (Scala) — crowd compute, tag extraction
db-course-flink/           Flink streaming ETL jobs (Java) — Kafka→HDFS Parquet
db-course-neo4j/           Neo4j graph jobs (Java) — co-visit graph, N-degree expansion
db-course-dining-frontend/ Vue 3 frontend for System A
db-course-crowd-frontend/  Vue 3 frontend for System B
config/                    Docker Compose + middleware init scripts (Hive DDL, HBase schemas, Kafka topics, etc.)
deploy/helm/               Helm chart (db-course) + deploy-infra.sh + onboard-student.sh — primary K8s deployment
deploy/k8s/                Residual K8s (cluster-level monitoring/, flink image build artifacts, hive-schema-init, nginx-strategy, student-rbac) — most manifests migrated to the Helm chart
scripts/data-generator/    Node.js synthetic data generator (Playwright + Markov chain user journeys)
docs/                      MkDocs documentation source
```

### Key Patterns

**Dual-system decoupling:** Systems A and B connect only through a log file (`/var/log/db-course/track/events.log`). System A writes track events via Logback; Flume picks them up and pushes to Kafka. This mirrors real industry decoupling.

**@Profile-based storage switching:** The crowd module defines service interfaces (`CrowdQueryService`, `GraphQueryService`, `AdCreativeReadService`) with multiple `@Profile`-annotated implementations:
- `service/hbase/CrowdQueryServiceHBaseImpl` vs `service/mysql/CrowdQueryServiceMysqlImpl`
- `service/neo4j/GraphQueryServiceNeo4jImpl` vs `service/mysql/GraphQueryServiceMysqlImpl`
- `service/mongo/AdCreativeReadServiceMongoImpl` vs `service/mysql/AdCreativeReadServiceMysqlImpl`

Each has a corresponding `application-{profile}.yml`. Switching profiles swaps the storage backend without code changes.

**BenchmarkController:** Activated with multiple profiles (e.g., `hbase,mysql`), uses `ApplicationContext.getBeansOfType()` to discover all implementations and run comparative latency benchmarks.

**Standard Spring Boot layering:** `@RestController → Service interface → @Service impl → MyBatis Mapper`. Constructor injection via Lombok `@RequiredArgsConstructor`.

**Lambda architecture pipeline:**
- Real-time: Flume → Kafka (16 partitions) → Flink (exactly-once) → HDFS Parquet
- Batch: DolphinScheduler DAG (daily 02:00) → Spark (crowd compute + tag extraction) → HBase BulkLoad / Neo4j
- Serving: Spring Boot API reads from HBase/Neo4j/MongoDB

**All big data jobs are scheduled via DolphinScheduler:**
- URL: `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`
- API Token: `7688403157ba1d4f13048d00f7c332c6`
- Project: `bigdata-mxk` (ID: `176241325779040`)
- Batch layer jobs (Spark crowd compute, tag extraction, HBase BulkLoad, Neo4j graph build) and Flink streaming jobs are all managed through DolphinScheduler DAGs.

**Spark jobs are Scala** (`db-course-spark/src/main/scala/`), Flink and Neo4j jobs are Java. The data generator uses Node.js with Playwright for browser-automation-based user journey simulation.

### Spring Boot App Conventions
- Entities in `db-course-common` use Lombok (`@Data`, `@Builder`, `@NoArgsConstructor`, `@AllArgsConstructor`)
- Custom annotations: `@StorageBackend`, `@TrackEventLog`
- `StorageContext` holds current profile/backend info
- Micrometer metrics exposed at `/actuator/prometheus` with custom `CrowdMetrics` instrumentation

### Frontend Conventions
- Vue 3 Composition API with `<script setup>` syntax
- Pinia stores for state, Axios for API calls
- API modules in `src/api/` mirror backend controller endpoints
- Client-side tracking SDK at `src/sdk/dine-tracker.js`

## Kubernetes Deployment (Helm 多租户)

部署由单个 Helm chart 驱动 (`deploy/helm/db-course/`)，通过 values profile 切换两层：**公用层**（hdfs/yarn/dolphinscheduler/kafka/hbase/zookeeper）部署一次到 `bigdata-infra-mxk`；**学生层**（mysql/redis/mongo/neo4j/hive-metastore + dining/crowd 应用）每学生独立命名空间 `db-course-<id>`。flink/spark 作业提交到公用 YARN（不部署 k8s 集群）。详见 `docs/deployment/handbook.md` 与设计文档 `docs/superpowers/specs/2026-06-24-helm-multi-tenant-deployment-design.md`。

- Teacher (shared infra, deploy/rebuild once into `bigdata-infra-mxk`):
  ```bash
  bash deploy/helm/deploy-infra.sh --rebuild     # 首次或灾备
  bash deploy/helm/deploy-infra.sh --status      # 查看公用层状态
  ```
- Student onboarding (per-student namespace `db-course-<id>`, shared HDFS isolated under `/db-course/<id>/`, per-student DolphinScheduler account+project):
  ```bash
  bash deploy/helm/onboard-student.sh <student-id>          # 部署 + init hooks + DS 账号
  bash deploy/helm/onboard-student.sh <student-id> --status # 查看
  bash deploy/helm/onboard-student.sh <student-id> --uninstall
  ```
- Chart layout: `deploy/helm/db-course/{Chart.yaml,values.yaml,profiles/{infra,tenant}.yaml,templates/{_helpers.tpl,_monitoring.tpl,configmap,secrets,namespace,infra/*,tenant/*,networking/*,hooks/*}}`. Profiles control which layer renders: `profiles/infra.yaml` enables `infra.*`; `profiles/tenant.yaml` enables `tenant.*`.
- Tenant naming derivation (in `_helpers.tpl`): tenant.id → namespace `db-course-<id>`, HDFS root `/db-course/<id>/`, MySQL dbs `db_course_{dining,crowd}_<id>` + `hive_metastore_<id>`, Kafka topic `track-raw-<id>`, HBase tables `crowd:<id>_{tag,packet}`, Neo4j dedicated instance (default `neo4j` db — Community Edition), DS project `db-course-<id>`.
- Connection addressing: tenant apps reach same-ns middleware via short names (`mysql-svc` etc.); shared infra reached via FQDN (`hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local`, DNS suffix `svc.sspu.local` not default `cluster.local`). spark/flink drivers run on公用 YARN (`10.100.1.114:8032`) so they must use FQDN for ALL services including tenant ones. Full connection strings + spark-submit/flink-run templates in `docs/deployment/connection-strings.md`.
- Monitoring: Cluster-level Prometheus + Grafana (not self-deployed by the chart). All chart pods carry `prometheus.io/scrape`, `prometheus.io/port`, `prometheus.io/path` annotations for automatic discovery. Grafana dashboards / exporters live in `deploy/k8s/monitoring/` (kept as cluster-level, outside the chart).
- Kubeconfig files: `student.yaml`, `teacher.yaml` (Rancher cluster at `bbt.sspu.edu.cn`).

### Shared Infrastructure (Namespace `bigdata-infra-mxk`)
- ResourceQuota: CPU request 64/limit 128, Memory request 256Gi/limit 512Gi, up to 60 pods, 25 PVCs, 2600Gi NFS + 500Gi JuiceFS storage.
- Shared services (FQDN): HDFS `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000`, YARN RM `10.100.1.114:8032`, Kafka `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092`, HBase ZK `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181`, DolphinScheduler API `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`.
- Container registry: `harbor.bbt.sspu.edu.cn/sspu/` (images like `dining-api:1.0.0`, `crowd-api:1.0.0`, etc.). spark/flink runtime images: `apache/spark:3.5.0`, `harbor.bbt.sspu.edu.cn/sspu/flink-hadoop:1.12.7` (full-reference runtime images from different registries).

> Legacy raw YAML under `deploy/k8s/` (the old `instructor-deploy.sh`/`student-deploy.sh` with `NS=cdp-course`) has been removed — replaced by the Helm chart. `deploy/k8s/monitoring/`, build artifacts (`infra/Dockerfile.flink-hadoop`, `flink-entrypoint.sh`, `yarn-nm-dns-sync.sh`), `hive-schema-init.yaml`, `nginx-strategy/`, and `student/student-rbac.yaml` are retained (not covered by the chart).

## CI/CD (GitLab CI)

Pipeline defined in `.gitlab-ci.yml` with three stages:

1. **build** (auto on master + MR): `backend-build` (Maven package), `dining-frontend-build`, `crowd-frontend-build` (npm build). Also `backend-test` (runs unit tests, `allow_failure: true` so test gaps don't block imaging).
2. **package** (auto on master only): Builds Docker images from CI-specific Dockerfiles (`Dockerfile.ci.*`) that COPY pre-built artifacts, then pushes to `harbor.bbt.sspu.edu.cn/sspu/` with both `$CI_COMMIT_SHORT_SHA` and `latest` tags.
3. **deploy** (manual button on master): `kubectl set image` rolling update to `bigdata-infra-mxk` namespace.

All images use China mirrors: Aliyun for Docker images, NJU for Maven, npmmirror for npm.

Required CI variables: `HARBOR_USERNAME`, `HARBOR_PASSWORD`, `KUBE_CONFIG` (base64-encoded kubeconfig).

CI Dockerfiles (`Dockerfile.ci.*`) are lightweight — single-stage, just copy artifact into runtime image. Multi-stage Dockerfiles (`Dockerfile.*`) still exist for local `docker build` without CI.

gitlab token：glpat-V1-dDwvImLb2EoyTd3DFs286MQp1OjEH.01.0w15l7f8i
