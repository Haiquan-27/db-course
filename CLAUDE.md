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
deploy/k8s/                Kubernetes manifests (infra, apps, monitoring, student RBAC)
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

## Kubernetes Deployment
- Instructor deploy: `bash deploy/k8s/instructor-deploy.sh`
- Student deploy: `bash deploy/k8s/student-deploy.sh`
- Per-student namespace isolation with RBAC (`deploy/k8s/student/student-rbac.yaml`)
- Monitoring: Prometheus + Grafana + JMX/MySQL/MongoDB/Redis exporters in `deploy/k8s/monitoring/`
- Kubeconfig files: `student.yaml`, `teacher.yaml` (Rancher cluster at `bbt.sspu.edu.cn`)
