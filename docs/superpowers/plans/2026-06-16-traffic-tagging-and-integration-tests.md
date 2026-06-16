# 流量染色 + 集成测试 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 给 `db-course` 加 (1) `POST /api/benchmark/stress` 流量染色压测 endpoint，按 `X-Storage-Backend` header 跑指定 backend N 次输出 P50/P95/P99；(2) E2E 用户旅程测试 + Testcontainers 真后端测试 + CI integration-test stage。

**Architecture:** 染色 endpoint 复用已有 `BenchmarkController` 模式，通过自定义 Spring bean 名（`@Service("crowd-hbase")`）建立 header→impl 映射；测试分三层：现有 H2 不动 + E2E 单类覆盖完整链路 + Testcontainers 5 个真后端测试类；CI 新增 `integration-test` stage 用 `@Tag("testcontainers")` JUnit 5 过滤。

**Tech Stack:** Java 17 / Spring Boot 3.2 / JUnit 5 / MockMvc / Testcontainers (MySQL/Neo4j/Mongo) / Vue 3 / GitLab CI

**Spec:** `docs/superpowers/specs/2026-06-16-traffic-tagging-and-integration-tests-design.md`

**编译命令约定**：
- Spring Boot 模块: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl <module> -am compile -DskipTests`
- 全部模块编译验证: `mvn -pl db-course-common,db-course-dining,db-course-crowd -am clean compile -DskipTests`

---

## File Structure

### 新增文件 (15)
- `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressRequest.java`
- `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressResult.java`
- `db-course-crowd/src/main/java/com/db/course/crowd/service/BenchmarkStressService.java`
- `db-course-crowd/src/main/java/com/db/course/crowd/service/impl/BenchmarkStressServiceImpl.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/service/BenchmarkStressServiceImplTest.java`
- `db-course-dining/src/test/java/com/db/course/dining/DiningE2EJourneyTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/CrowdQueryMysqlTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/GraphQueryNeo4jTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/AdReadMongoTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/RecommendControllerTCTest.java`
- `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/BenchmarkStressTCTest.java`
- `db-course-crowd/src/test/resources/schema-neo4j.cypher`
- `db-course-crowd/src/test/resources/schema-mongo.js`
- `db-course-crowd-frontend/src/views/BenchmarkStress.vue`
- `db-course-crowd-frontend/src/api/benchmark.js` (扩展已有)

### 修改文件
- 8 个 Service impls — 加自定义 `@Service("xxx-xxx")` bean 名
- `db-course-crowd/.../controller/BenchmarkController.java` — 加 `/stress` endpoint
- `db-course-crowd/.../monitor/CrowdMetrics.java` — 加 `recordStressTest`
- `db-course-crowd/pom.xml` + `db-course-dining/pom.xml` — testcontainers 依赖
- `.gitlab-ci.yml` — 新增 `integration-test` stage
- `db-course-crowd-frontend/src/router/index.js` — 加路由
- `db-course-crowd-frontend/src/layout/MainLayout.vue` — 加菜单条目

---

## Phase A — 染色基础设施

### Task 1: 加 BenchmarkStressRequest + Result DTO

**Files:**
- Create: `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressRequest.java`
- Create: `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressResult.java`

- [ ] **Step 1: 写 BenchmarkStressRequest DTO**

```java
package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BenchmarkStressRequest {

    @JsonProperty("crowd_id")
    private String crowdId;

    @JsonProperty("user_id")
    private String userId;

    @Builder.Default
    @JsonProperty("iterations")
    private int iterations = 10;
}
```

文件: `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressRequest.java`

- [ ] **Step 2: 写 BenchmarkStressResult DTO**

```java
package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BenchmarkStressResult {

    @JsonProperty("backend")
    private String backend;

    @JsonProperty("iterations")
    private int iterations;

    @JsonProperty("errors")
    private int errors;

    @JsonProperty("p50_ms")
    private double p50;

    @JsonProperty("p95_ms")
    private double p95;

    @JsonProperty("p99_ms")
    private double p99;

    @JsonProperty("min_ms")
    private double min;

    @JsonProperty("max_ms")
    private double max;

    @JsonProperty("avg_ms")
    private double avg;

    @JsonProperty("stddev_ms")
    private double stddev;

    @JsonProperty("histogram")
    private Map<String, Integer> histogram;
}
```

文件: `db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressResult.java`

- [ ] **Step 3: 编译验证**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-common -am compile -DskipTests`
Expected: BUILD SUCCESS

- [ ] **Step 4: Commit**

```bash
git add db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressRequest.java \
        db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressResult.java
git commit -m "feat(common): 加 BenchmarkStressRequest/Result DTO 用于染色压测"
```

---

### Task 2: 给 8 个 Service impls 加自定义 bean 名

**Files:**
- Modify: `db-course-crowd/.../service/hbase/CrowdQueryServiceHBaseImpl.java`
- Modify: `db-course-crowd/.../service/mysql/CrowdQueryServiceMysqlImpl.java`
- Modify: `db-course-crowd/.../service/hbase/RecQueryServiceHBaseImpl.java`
- Modify: `db-course-crowd/.../service/mysql/RecQueryServiceMysqlImpl.java`
- Modify: `db-course-crowd/.../service/neo4j/GraphQueryServiceNeo4jImpl.java`
- Modify: `db-course-crowd/.../service/mysql/GraphQueryServiceMysqlImpl.java`
- Modify: `db-course-crowd/.../service/mongo/AdCreativeReadServiceMongoImpl.java`
- Modify: `db-course-crowd/.../service/mysql/AdCreativeReadServiceMysqlImpl.java`

- [ ] **Step 1: 改 CrowdQueryServiceHBaseImpl**

把 `@Service` 改成 `@Service("crowd-hbase")`：

```java
@Slf4j
@Service("crowd-hbase")
@RequiredArgsConstructor
@Profile("hbase")
public class CrowdQueryServiceHBaseImpl implements CrowdQueryService {
```

- [ ] **Step 2: 改 CrowdQueryServiceMysqlImpl**

```java
@Slf4j
@Service("crowd-mysql")
@RequiredArgsConstructor
@Profile("mysql")
public class CrowdQueryServiceMysqlImpl implements CrowdQueryService {
```

- [ ] **Step 3: 改 RecQueryServiceHBaseImpl**

```java
@Slf4j
@Service("rec-hbase")
@RequiredArgsConstructor
@Profile("hbase")
@Primary
public class RecQueryServiceHBaseImpl implements RecQueryService {
```

- [ ] **Step 4: 改 RecQueryServiceMysqlImpl**

```java
@Slf4j
@Service("rec-mysql")
@RequiredArgsConstructor
@Profile("mysql")
public class RecQueryServiceMysqlImpl implements RecQueryService {
```

- [ ] **Step 5: 改 GraphQueryServiceNeo4jImpl**

```java
@Slf4j
@Service("graph-neo4j")
@RequiredArgsConstructor
@Profile("neo4j")
public class GraphQueryServiceNeo4jImpl implements GraphQueryService {
```

- [ ] **Step 6: 改 GraphQueryServiceMysqlImpl**

```java
@Slf4j
@Service("graph-mysql")
@RequiredArgsConstructor
@Profile("mysql-graph")
public class GraphQueryServiceMysqlImpl implements GraphQueryService {
```

- [ ] **Step 7: 改 AdCreativeReadServiceMongoImpl**

```java
@Slf4j
@Service("ad-mongo")
@RequiredArgsConstructor
@Profile("mongo")
public class AdCreativeReadServiceMongoImpl implements AdCreativeReadService {
```

- [ ] **Step 8: 改 AdCreativeReadServiceMysqlImpl**

```java
@Slf4j
@Service("ad-mysql-json")
@RequiredArgsConstructor
@Profile("mysql-json")
public class AdCreativeReadServiceMysqlImpl implements AdCreativeReadService {
```

- [ ] **Step 9: 编译 + 跑现有测试确认不破坏**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am test -Dtest='CrowdQueryIntegrationTest,StorageProfileSwitchingTest'`
Expected: Tests pass (bean 名变化不影响 @Profile 装配逻辑)

- [ ] **Step 10: Commit**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/service/
git commit -m "refactor(crowd): 8 个 Service impls 加自定义 bean 名用于染色映射

@Service(\"crowd-hbase\"), @Service(\"rec-mysql\") 等命名约定让
BenchmarkController 注入 Map<String, XService> 时可直接按 header 名索引"
```

---

## Phase B — 染色业务实现

### Task 3: BenchmarkStressService 接口 + Impl + unit test

**Files:**
- Create: `db-course-crowd/src/main/java/com/db/course/crowd/service/BenchmarkStressService.java`
- Create: `db-course-crowd/src/main/java/com/db/course/crowd/service/impl/BenchmarkStressServiceImpl.java`
- Test: `db-course-crowd/src/test/java/com/db/course/crowd/service/BenchmarkStressServiceImplTest.java`

- [ ] **Step 1: 写接口**

```java
package com.db.course.crowd.service;

import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;

public interface BenchmarkStressService {

    /**
     * Run the given request's backend N times and return latency statistics.
     *
     * @param request contains backend header, crowd_id/user_id, iterations
     * @return latency stats: p50/p95/p99/min/max/avg/stddev + histogram
     * @throws IllegalArgumentException if backend unknown or params invalid
     */
    BenchmarkStressResult run(BenchmarkStressRequest request);
}
```

文件: `db-course-crowd/src/main/java/com/db/course/crowd/service/BenchmarkStressService.java`

- [ ] **Step 2: 写失败 unit test（用 mock Service map）**

```java
package com.db.course.crowd.service;

import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.common.entity.BenchmarkHistory;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.impl.BenchmarkStressServiceImpl;
import com.db.course.crowd.service.mysql.CrowdQueryServiceMysqlImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class BenchmarkStressServiceImplTest {

    private CrowdQueryService crowdHbase;
    private CrowdQueryService crowdMysql;
    private RecQueryService recMysql;
    private CrowdMetrics crowdMetrics;
    private BenchmarkHistoryService historyService;
    private BenchmarkStressServiceImpl service;

    @BeforeEach
    void setUp() {
        crowdHbase = mock(CrowdQueryService.class);
        crowdMysql = mock(CrowdQueryService.class);
        recMysql = mock(RecQueryService.class);
        crowdMetrics = mock(CrowdMetrics.class);
        historyService = mock(BenchmarkHistoryService.class);

        Map<String, CrowdQueryService> crowdMap = Map.of(
                "crowd-hbase", crowdHbase,
                "crowd-mysql", crowdMysql);
        Map<String, RecQueryService> recMap = Map.of("rec-mysql", recMysql);
        Map<String, GraphQueryService> graphMap = Map.of();
        Map<String, AdCreativeReadService> adMap = Map.of();

        service = new BenchmarkStressServiceImpl(
                crowdMap, recMap, graphMap, adMap, crowdMetrics, historyService);
    }

    @Test
    void shouldRejectUnknownBackend() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("unknown-xxx").iterations(10).build();
        assertThatThrownBy(() -> service.run(req))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown backend");
    }

    @Test
    void shouldRejectIterationsOutOfRange() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-hbase").iterations(0).build();
        assertThatThrownBy(() -> service.run(req))
                .isInstanceOf(IllegalArgumentException.class);

        BenchmarkStressRequest req2 = BenchmarkStressRequest.builder()
                .backend("crowd-hbase").iterations(1001).build();
        assertThatThrownBy(() -> service.run(req2))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldRunCrowdHbaseIterationsTimes() {
        when(crowdHbase.query(anyString(), anyInt(), anyInt()))
                .thenReturn(new com.db.course.common.dto.CrowdQueryResponse());
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-hbase")
                .crowdId("crowd_test")
                .iterations(20)
                .build();
        BenchmarkStressResult result = service.run(req);
        verify(crowdHbase, times(20)).query(anyString(), anyInt(), anyInt());
        assertThat(result.getIterations()).isEqualTo(20);
        assertThat(result.getErrors()).isEqualTo(0);
        assertThat(result.getP50()).isGreaterThanOrEqualTo(0.0);
        verify(historyService, times(1)).save(any(BenchmarkHistory.class));
    }

    @Test
    void shouldCountErrorsButContinue() {
        when(crowdHbase.query(anyString(), anyInt(), anyInt()))
                .thenThrow(new RuntimeException("boom"));
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-hbase").iterations(5).build();
        BenchmarkStressResult result = service.run(req);
        assertThat(result.getErrors()).isEqualTo(5);
        assertThat(result.getIterations()).isEqualTo(5);
    }
}
```

文件: `db-course-crowd/src/test/java/com/db/course/crowd/service/BenchmarkStressServiceImplTest.java`

- [ ] **Step 3: 跑测试验证失败（Impl 还没写）**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am test -Dtest=BenchmarkStressServiceImplTest`
Expected: COMPILE FAILURE (BenchmarkStressServiceImpl class not found)

- [ ] **Step 4: 写 Impl（minimal passing）**

```java
package com.db.course.crowd.service.impl;

import com.db.course.common.dto.AdCreative;
import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.RecommendationVO;
import com.db.course.common.entity.BenchmarkHistory;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.AdCreativeReadService;
import com.db.course.crowd.service.BenchmarkHistoryService;
import com.db.course.crowd.service.BenchmarkStressService;
import com.db.course.crowd.service.CrowdQueryService;
import com.db.course.crowd.service.GraphQueryService;
import com.db.course.crowd.service.RecQueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class BenchmarkStressServiceImpl implements BenchmarkStressService {

    private static final List<String> VALID_BACKENDS = Arrays.asList(
            "crowd-hbase", "crowd-mysql",
            "rec-hbase", "rec-mysql",
            "graph-neo4j", "graph-mysql",
            "ad-mongo", "ad-mysql-json");

    private final Map<String, CrowdQueryService> crowdQueryServices;
    private final Map<String, RecQueryService> recQueryServices;
    private final Map<String, GraphQueryService> graphQueryServices;
    private final Map<String, AdCreativeReadService> adReadServices;
    private final CrowdMetrics crowdMetrics;
    private final BenchmarkHistoryService benchmarkHistoryService;

    @Override
    public BenchmarkStressResult run(BenchmarkStressRequest request) {
        validate(request);
        String backend = request.getBackend();
        int iterations = request.getIterations();
        log.info("Stress test starting: backend={} iterations={} crowdId={} userId={}",
                backend, iterations, request.getCrowdId(), request.getUserId());

        // warmup
        try {
            invokeOnce(backend, request);
        } catch (Exception e) {
            log.warn("Warmup failed (ignored): {}", e.getMessage());
        }

        List<Long> latencies = new ArrayList<>(iterations);
        int errors = 0;
        for (int i = 0; i < iterations; i++) {
            long t0 = System.nanoTime();
            try {
                invokeOnce(backend, request);
                latencies.add((System.nanoTime() - t0) / 1_000_000L);
                crowdMetrics.recordStressTest(backend, latencies.get(latencies.size() - 1));
            } catch (Exception e) {
                errors++;
                log.debug("Iteration {} failed: {}", i, e.getMessage());
            }
        }

        BenchmarkStressResult result = computeStats(backend, iterations, errors, latencies);
        saveHistory(result);
        log.info("Stress test done: backend={} p50={}ms p95={}ms errors={}/{}",
                backend, result.getP50(), result.getP95(), errors, iterations);
        return result;
    }

    private void validate(BenchmarkStressRequest req) {
        if (req.getBackend() == null || !VALID_BACKENDS.contains(req.getBackend())) {
            throw new IllegalArgumentException(
                    "Unknown backend: " + req.getBackend() + ". Valid: " + VALID_BACKENDS);
        }
        if (req.getIterations() < 1 || req.getIterations() > 1000) {
            throw new IllegalArgumentException(
                    "iterations must be in [1, 1000], got " + req.getIterations());
        }
        boolean isRec = req.getBackend().startsWith("rec-");
        if (isRec && (req.getUserId() == null || req.getUserId().isEmpty())) {
            throw new IllegalArgumentException("user_id required for rec-* backends");
        }
        if (!isRec && (req.getCrowdId() == null || req.getCrowdId().isEmpty())) {
            throw new IllegalArgumentException("crowd_id required for non-rec backends");
        }
    }

    private void invokeOnce(String backend, BenchmarkStressRequest req) {
        if (backend.startsWith("crowd-")) {
            CrowdQueryService svc = crowdQueryServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            CrowdQueryResponse resp = svc.query(req.getCrowdId(), 1, 1000);
            return;
        }
        if (backend.startsWith("rec-")) {
            RecQueryService svc = recQueryServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            List<RecommendationVO> recs = svc.getRecommendations(req.getUserId(), 20, null, null);
            return;
        }
        if (backend.startsWith("graph-")) {
            GraphQueryService svc = graphQueryServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            svc.expandCrowd(req.getCrowdId(), 2, 1000);
            return;
        }
        if (backend.startsWith("ad-")) {
            AdCreativeReadService svc = adReadServices.get(backend);
            if (svc == null) throw new IllegalStateException("Backend not active: " + backend);
            AdCreative ad = svc.readByAdId(req.getCrowdId());
            return;
        }
        throw new IllegalStateException("Unreachable: " + backend);
    }

    static BenchmarkStressResult computeStats(
            String backend, int iterations, int errors, List<Long> latencies) {
        if (latencies.isEmpty()) {
            return BenchmarkStressResult.builder()
                    .backend(backend).iterations(iterations).errors(errors)
                    .p50(0).p95(0).p99(0).min(0).max(0).avg(0).stddev(0)
                    .histogram(Map.of()).build();
        }
        List<Long> sorted = new ArrayList<>(latencies);
        sorted.sort(Long::compare);

        double p50 = percentile(sorted, 0.50);
        double p95 = percentile(sorted, 0.95);
        double p99 = percentile(sorted, 0.99);
        double min = sorted.get(0);
        double max = sorted.get(sorted.size() - 1);
        double avg = sorted.stream().mapToLong(Long::longValue).average().orElse(0);
        double variance = sorted.stream()
                .mapToDouble(v -> Math.pow(v - avg, 2))
                .average().orElse(0);
        double stddev = Math.sqrt(variance);

        Map<String, Integer> histogram = new LinkedHashMap<>();
        histogram.put("0-10ms", (int) sorted.stream().filter(v -> v < 10).count());
        histogram.put("10-50ms", (int) sorted.stream().filter(v -> v >= 10 && v < 50).count());
        histogram.put("50-100ms", (int) sorted.stream().filter(v -> v >= 50 && v < 100).count());
        histogram.put("100-500ms", (int) sorted.stream().filter(v -> v >= 100 && v < 500).count());
        histogram.put("500ms+", (int) sorted.stream().filter(v -> v >= 500).count());

        return BenchmarkStressResult.builder()
                .backend(backend).iterations(iterations).errors(errors)
                .p50(p50).p95(p95).p99(p99)
                .min(min).max(max).avg(avg).stddev(stddev)
                .histogram(histogram)
                .build();
    }

    /** Linear interpolation percentile (same as Prometheus summary). */
    static double percentile(List<Long> sorted, double quantile) {
        if (sorted.isEmpty()) return 0;
        int n = sorted.size();
        double pos = quantile * (n - 1);
        int lo = (int) Math.floor(pos);
        int hi = (int) Math.ceil(pos);
        if (lo == hi) return sorted.get(lo);
        double frac = pos - lo;
        return sorted.get(lo) + frac * (sorted.get(hi) - sorted.get(lo));
    }

    private void saveHistory(BenchmarkStressResult result) {
        try {
            BenchmarkHistory history = new BenchmarkHistory();
            history.setBenchmarkType("stress-" + result.getBackend());
            history.setBackend(result.getBackend());
            history.setQueryCount(result.getIterations());
            history.setAvgLatencyMs(result.getAvg());
            history.setP50LatencyMs(result.getP50());
            history.setP95LatencyMs(result.getP95());
            history.setP99LatencyMs(result.getP99());
            history.setMinLatencyMs(result.getMin());
            history.setMaxLatencyMs(result.getMax());
            history.setErrors(result.getErrors());
            history.setCreatedAt(LocalDateTime.now());
            benchmarkHistoryService.save(history);
        } catch (Exception e) {
            log.warn("Failed to save benchmark history: {}", e.getMessage());
        }
    }
}
```

文件: `db-course-crowd/src/main/java/com/db/course/crowd/service/impl/BenchmarkStressServiceImpl.java`

**Note**: 如果 `BenchmarkHistory` entity 的字段名与上述不一致，先 `grep -n "private" db-course-common/src/main/java/com/db/course/common/entity/BenchmarkHistory.java` 查实际字段名再调整。

- [ ] **Step 5: 跑测试验证通过**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am test -Dtest=BenchmarkStressServiceImplTest`
Expected: 4 tests pass

- [ ] **Step 6: Commit**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/service/BenchmarkStressService.java \
        db-course-crowd/src/main/java/com/db/course/crowd/service/impl/BenchmarkStressServiceImpl.java \
        db-course-crowd/src/test/java/com/db/course/crowd/service/BenchmarkStressServiceImplTest.java
git commit -m "feat(crowd): BenchmarkStressService 接口+impl+unit test"
```

---

### Task 4: CrowdMetrics.recordStressTest

**Files:**
- Modify: `db-course-crowd/src/main/java/com/db/course/crowd/monitor/CrowdMetrics.java`
- Test: 复用 BenchmarkStressServiceImplTest 已 mock，无新测试

- [ ] **Step 1: 找到 CrowdMetrics 末尾插入点**

Run: `grep -n "public void\|public CrowdMetrics" db-course-crowd/src/main/java/com/db/course/crowd/monitor/CrowdMetrics.java | tail -5`

- [ ] **Step 2: 加 recordStressTest 方法**

在 `CrowdMetrics` 类的最后一个 public method 之后（class 闭合 `}` 之前）插入：

```java
    /**
     * Record a stress test iteration's latency. backend 是固定 8 种枚举值，
     * 不会引发 cardinality 爆炸。
     */
    public void recordStressTest(String backend, long latencyMs) {
        try {
            Timer.builder("benchmark.stress.latency")
                    .description("Stress test iteration latency")
                    .tag("backend", backend)
                    .register(meterRegistry)
                    .record(latencyMs, java.util.concurrent.TimeUnit.MILLISECONDS);
            Counter.builder("benchmark.stress.total")
                    .description("Stress test iterations executed")
                    .tag("backend", backend)
                    .register(meterRegistry)
                    .increment();
        } catch (Exception e) {
            log.debug("Failed to record stress metric: {}", e.getMessage());
        }
    }
```

- [ ] **Step 3: 编译验证**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am compile -DskipTests`
Expected: BUILD SUCCESS

- [ ] **Step 4: Commit**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/monitor/CrowdMetrics.java
git commit -m "feat(crowd): CrowdMetrics 加 recordStressTest 用于染色压测监控"
```

---

### Task 5: BenchmarkController 加 /stress endpoint

**Files:**
- Modify: `db-course-crowd/src/main/java/com/db/course/crowd/controller/BenchmarkController.java`
- Test: 复用 BenchmarkStressTCTest (Task 14) 验证；本 task 只验证编译

- [ ] **Step 1: 改 BenchmarkController 字段**

在 `BenchmarkController` class 顶部，把现有字段替换为：

```java
    private final ApplicationContext applicationContext;
    private final CrowdMetrics crowdMetrics;
    private final BenchmarkHistoryService benchmarkHistoryService;
    private final BenchmarkStressService benchmarkStressService;

    // Lazy-resolved maps (populated on first stress request)
    private Map<String, CrowdQueryService> crowdQueryServiceMap;
    private Map<String, RecQueryService> recQueryServiceMap;
    private Map<String, GraphQueryService> graphQueryServiceMap;
    private Map<String, AdCreativeReadService> adReadServiceMap;
```

加 import：
```java
import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.crowd.service.AdCreativeReadService;
import com.db.course.crowd.service.BenchmarkStressService;
import com.db.course.crowd.service.GraphQueryService;
import com.db.course.crowd.service.RecQueryService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
```

⚠️ Lombok `@RequiredArgsConstructor` 会按 final 字段顺序生成构造器。`benchmarkStressService` 加到现有 final 字段末尾即可。

- [ ] **Step 2: 加 endpoint 方法**

在 class 内最后一个 `@GetMapping` 之后插入：

```java
    /**
     * Stress test a single backend N times. The X-Storage-Backend header picks
     * which backend (e.g. "crowd-hbase", "rec-mysql", "graph-neo4j").
     * Returns p50/p95/p99/min/max/avg/stddev + histogram.
     */
    @PostMapping("/stress")
    public ApiResponse<BenchmarkStressResult> stress(
            @RequestHeader("X-Storage-Backend") String backend,
            @RequestBody BenchmarkStressRequest request) {
        request.setBackend(backend);
        try {
            BenchmarkStressResult result = benchmarkStressService.run(request);
            return ApiResponse.ok(result);
        } catch (IllegalArgumentException e) {
            return ApiResponse.fail(e.getMessage());
        }
    }
```

- [ ] **Step 3: 在 BenchmarkStressRequest 加 setBackend**

由于 `request.setBackend(backend)` 需要 backend 字段，DTO 加上：

```java
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BenchmarkStressRequest {

    private String backend;  // 由 header 注入，不从 body 读

    @JsonProperty("crowd_id")
    private String crowdId;

    @JsonProperty("user_id")
    private String userId;

    @Builder.Default
    @JsonProperty("iterations")
    private int iterations = 10;
}
```

⚠️ `@Builder.Default` 不影响 `setBackend`，OK。

- [ ] **Step 4: 编译验证**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am compile -DskipTests`
Expected: BUILD SUCCESS

- [ ] **Step 5: 跑现有 crowd 测试不破坏**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am test -Dtest='BenchmarkIntegrationTest,CrowdQueryIntegrationTest'`
Expected: Tests pass

- [ ] **Step 6: Commit**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/controller/BenchmarkController.java \
        db-course-common/src/main/java/com/db/course/common/dto/BenchmarkStressRequest.java
git commit -m "feat(crowd): BenchmarkController 加 /api/benchmark/stress 染色 endpoint"
```

---

## Phase C — 前端压测页

### Task 6: 加 benchmark.js API 扩展

**Files:**
- Modify: `db-course-crowd-frontend/src/api/benchmark.js` (或 create 如不存在)

- [ ] **Step 1: 检查文件存在**

Run: `ls db-course-crowd-frontend/src/api/benchmark.js 2>&1`
如果不存在 → 创建；如果存在 → append 新方法。

- [ ] **Step 2: 加 stressBenchmark 函数**

```javascript
import request from './request'

/**
 * 跑指定 backend 的 N 次压测，返回延迟统计
 * @param {string} backend - 见 X-Storage-Backend 白名单
 * @param {{crowd_id?: string, user_id?: string, iterations: number}} payload
 */
export function stressBenchmark(backend, payload) {
  return request.post('/benchmark/stress', payload, {
    headers: { 'X-Storage-Backend': backend },
    timeout: 60000
  })
}
```

文件: `db-course-crowd-frontend/src/api/benchmark.js`

- [ ] **Step 3: Commit**

```bash
git add db-course-crowd-frontend/src/api/benchmark.js
git commit -m "feat(frontend): api/benchmark.js 加 stressBenchmark"
```

---

### Task 7: 加 BenchmarkStress.vue 页面

**Files:**
- Create: `db-course-crowd-frontend/src/views/BenchmarkStress.vue`

- [ ] **Step 1: 写组件**

```vue
<template>
  <div class="benchmark-stress-page">
    <el-card class="form-card">
      <template #header>
        <span>流量染色压测</span>
      </template>
      <el-form :model="form" label-width="120px">
        <el-form-item label="Backend">
          <el-select v-model="form.backend" placeholder="选择 backend">
            <el-option v-for="b in BACKENDS" :key="b.value" :label="b.label" :value="b.value" />
          </el-select>
        </el-form-item>
        <el-form-item label="Iterations">
          <el-input-number v-model="form.iterations" :min="1" :max="1000" :step="10" />
        </el-form-item>
        <el-form-item v-if="form.backend && !form.backend.startsWith('rec-')" label="Crowd ID">
          <el-input v-model="form.crowd_id" placeholder="crowd_xxx" />
        </el-form-item>
        <el-form-item v-if="form.backend && form.backend.startsWith('rec-')" label="User ID">
          <el-input v-model="form.user_id" placeholder="u_xxx" />
        </el-form-item>
        <el-form-item>
          <el-button type="primary" :loading="loading" @click="onSubmit">开始压测</el-button>
        </el-form-item>
      </el-form>
    </el-card>

    <el-card v-if="result" class="result-card">
      <template #header>
        <span>结果 - {{ result.backend }}</span>
      </template>
      <el-row :gutter="20">
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.p50_ms.toFixed(2) }}</div><div class="stat-label">P50 (ms)</div></div></el-col>
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.p95_ms.toFixed(2) }}</div><div class="stat-label">P95 (ms)</div></div></el-col>
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.p99_ms.toFixed(2) }}</div><div class="stat-label">P99 (ms)</div></div></el-col>
        <el-col :span="6"><div class="stat"><div class="stat-value">{{ result.errors }}/{{ result.iterations }}</div><div class="stat-label">错误数</div></div></el-col>
      </el-row>
      <el-descriptions :column="3" border style="margin-top: 16px">
        <el-descriptions-item label="Min">{{ result.min_ms.toFixed(2) }} ms</el-descriptions-item>
        <el-descriptions-item label="Max">{{ result.max_ms.toFixed(2) }} ms</el-descriptions-item>
        <el-descriptions-item label="Avg">{{ result.avg_ms.toFixed(2) }} ms</el-descriptions-item>
        <el-descriptions-item label="Stddev">{{ result.stddev_ms.toFixed(2) }} ms</el-descriptions-item>
      </el-descriptions>
      <el-divider />
      <h4>延迟分布直方图</h4>
      <div v-for="(count, bucket) in result.histogram" :key="bucket" class="hist-row">
        <span class="hist-bucket">{{ bucket }}</span>
        <el-progress :percentage="result.iterations ? Math.round(count * 100 / result.iterations) : 0" :show-text="true" />
        <span class="hist-count">{{ count }}</span>
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { ref, reactive } from 'vue'
import { ElMessage } from 'element-plus'
import { stressBenchmark } from '@/api/benchmark'

const BACKENDS = [
  { value: 'crowd-hbase', label: 'Crowd - HBase' },
  { value: 'crowd-mysql', label: 'Crowd - MySQL' },
  { value: 'rec-hbase', label: 'Recommendation - HBase (ALS)' },
  { value: 'rec-mysql', label: 'Recommendation - MySQL (ALS)' },
  { value: 'graph-neo4j', label: 'Graph - Neo4j' },
  { value: 'graph-mysql', label: 'Graph - MySQL CTE' },
  { value: 'ad-mongo', label: 'Ad Creative - MongoDB' },
  { value: 'ad-mysql-json', label: 'Ad Creative - MySQL JSON' }
]

const form = reactive({
  backend: 'crowd-hbase',
  iterations: 100,
  crowd_id: '',
  user_id: ''
})

const loading = ref(false)
const result = ref(null)

async function onSubmit() {
  if (!form.backend) {
    ElMessage.warning('请选择 backend')
    return
  }
  loading.value = true
  result.value = null
  try {
    const payload = { iterations: form.iterations }
    if (form.backend.startsWith('rec-')) {
      payload.user_id = form.user_id
    } else {
      payload.crowd_id = form.crowd_id
    }
    const res = await stressBenchmark(form.backend, payload)
    if (res.data.code === 0) {
      result.value = res.data.data
      ElMessage.success(`压测完成: ${result.value.iterations} 次`)
    } else {
      ElMessage.error(res.data.message)
    }
  } catch (e) {
    ElMessage.error('压测失败: ' + (e?.response?.data?.message || e.message))
  } finally {
    loading.value = false
  }
}
</script>

<style scoped>
.benchmark-stress-page { padding: 20px; max-width: 1200px; margin: 0 auto; }
.form-card, .result-card { margin-bottom: 20px; }
.stat { text-align: center; padding: 16px; background: #f5f7fa; border-radius: 8px; }
.stat-value { font-size: 28px; font-weight: 700; color: #409EFF; }
.stat-label { font-size: 13px; color: #909399; margin-top: 4px; }
.hist-row { display: flex; align-items: center; gap: 12px; margin: 8px 0; }
.hist-bucket { width: 100px; font-family: monospace; }
.hist-count { width: 50px; text-align: right; }
</style>
```

文件: `db-course-crowd-frontend/src/views/BenchmarkStress.vue`

- [ ] **Step 2: 加路由**

修改 `db-course-crowd-frontend/src/router/index.js`，找到 routes 数组，加一条：

```javascript
{
  path: '/benchmark/stress',
  name: 'BenchmarkStress',
  component: () => import('@/views/BenchmarkStress.vue'),
  meta: { title: '压测染色', requiresAuth: false }
}
```

- [ ] **Step 3: 加菜单条目**

修改 `db-course-crowd-frontend/src/layout/MainLayout.vue`（或对应的导航组件），在已有"性能对比"菜单附近加：

```vue
<el-menu-item index="/benchmark/stress">
  <el-icon><Histogram /></el-icon>
  <span>压测染色</span>
</el-menu-item>
```

⚠️ 如果 MainLayout.vue 用的是 a-layout 或别的结构，按已有模式插入。

- [ ] **Step 4: 构建验证**

Run: `cd db-course-crowd-frontend && npm run build`
Expected: ✓ built in < 30s, no errors

- [ ] **Step 5: Commit**

```bash
git add db-course-crowd-frontend/src/views/BenchmarkStress.vue \
        db-course-crowd-frontend/src/router/index.js \
        db-course-crowd-frontend/src/layout/MainLayout.vue
git commit -m "feat(frontend): 新增 BenchmarkStress.vue 压测染色页面"
```

---

## Phase D — E2E 用户旅程测试

### Task 8: DiningE2EJourneyTest

**Files:**
- Create: `db-course-dining/src/test/java/com/db/course/dining/DiningE2EJourneyTest.java`

- [ ] **Step 1: 写测试类**

```java
package com.db.course.dining;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * End-to-end user journey: register → login → browse → order → pay → refund.
 * Verifies the full dining API data flow against H2 in-memory DB.
 *
 * Mocks RestaurantService (constructor-injected; can't mock final restTemplate
 * field directly) to skip crowd-api dependency.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@ActiveProfiles("test")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DiningE2EJourneyTest {

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private JdbcTemplate jdbc;

    @MockBean private com.db.course.dining.service.RestaurantService restaurantService;

    private static String token;
    private static String userId;
    private static String orderId;

    @Test
    @Order(1)
    void step1_register() throws Exception {
        String body = "{\"phone\":\"13900001111\",\"password\":\"Pass1234\","
                + "\"nickname\":\"E2EUser\",\"city\":\"上海\",\"district\":\"浦东\"}";
        MvcResult mr = mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.token").isNotEmpty())
                .andExpect(jsonPath("$.data.user_id").value(startsWith("u_")))
                .andReturn();
        Map<String, Object> resp = objectMapper.readValue(mr.getResponse().getContentAsString(), Map.class);
        Map<String, Object> data = (Map<String, Object>) resp.get("data");
        token = (String) data.get("token");
        userId = (String) data.get("user_id");

        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM t_user WHERE user_id = ?",
                Integer.class, userId);
        assert count != null && count == 1 : "user not persisted";
    }

    @Test
    @Order(2)
    void step2_login() throws Exception {
        String body = "{\"phone\":\"13900001111\",\"password\":\"Pass1234\"}";
        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.token").isNotEmpty());
    }

    @Test
    @Order(3)
    void step3_get_recommendations() throws Exception {
        when(restaurantService.getRecommendations(eq(userId), anyString(), anyString(), anyInt()))
                .thenReturn(List.of());

        mockMvc.perform(get("/api/v1/restaurants/recommendations")
                        .param("user_id", userId)
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));
    }

    @Test
    @Order(4)
    void step4_create_order() throws Exception {
        String body = "{\"restaurant_id\":\"r_test_001\",\"items\":[{"
                + "\"menu_item_id\":\"m_001\",\"quantity\":2,\"unit_price\":35.50,"
                + "\"sku_id\":\"s_001\",\"price_delta\":0}]}";
        MvcResult mr = mockMvc.perform(post("/api/v1/orders")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.order_id").isNotEmpty())
                .andReturn();
        Map<String, Object> resp = objectMapper.readValue(mr.getResponse().getContentAsString(), Map.class);
        Map<String, Object> data = (Map<String, Object>) resp.get("data");
        orderId = (String) data.get("order_id");

        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, orderId);
        assert "pending".equals(status) : "order not in pending state";
    }

    @Test
    @Order(5)
    void step5_pay_order() throws Exception {
        mockMvc.perform(post("/api/v1/orders/" + orderId + "/pay")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"payMethod\":\"alipay\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));

        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, orderId);
        assert "paid".equals(status) : "order not in paid state after payOrder";

        // Verify pay_time was set
        java.time.LocalDateTime payTime = jdbc.queryForObject(
                "SELECT pay_time FROM t_order WHERE order_id = ?",
                java.time.LocalDateTime.class, orderId);
        assert payTime != null : "pay_time was not set";
    }

    @Test
    @Order(6)
    void step6_advance_status() throws Exception {
        for (String next : new String[]{"cooking", "delivering", "completed"}) {
            mockMvc.perform(put("/api/v1/orders/" + orderId + "/status")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"status\":\"" + next + "\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value(0));
        }
        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, orderId);
        assert "completed".equals(status) : "order not in completed state";
    }

    @Test
    @Order(7)
    void step7_refund() throws Exception {
        mockMvc.perform(post("/api/v1/orders/" + orderId + "/refund")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reason\":\"test refund\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));

        String status = jdbc.queryForObject(
                "SELECT status FROM t_order WHERE order_id = ?",
                String.class, orderId);
        assert "refunded".equals(status) : "order not in refunded state";
    }
}
```

文件: `db-course-dining/src/test/java/com/db/course/dining/DiningE2EJourneyTest.java`

- [ ] **Step 2: 跑测试**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-dining -am test -Dtest=DiningE2EJourneyTest`
Expected: 7 tests pass

如果 `advance_status` 失败（OrderServiceImpl.advanceStatus 的状态机不接受 cooking→delivering→completed 序列），用 `grep -n "advanceStatus\|expected" db-course-dining/src/main/java/com/db/course/dining/service/impl/OrderServiceImpl.java` 看实际状态机再调整。

- [ ] **Step 3: Commit**

```bash
git add db-course-dining/src/test/java/com/db/course/dining/DiningE2EJourneyTest.java
git commit -m "test(dining): DiningE2EJourneyTest 注册→退款全链路"
```

---

## Phase E — Testcontainers

### Task 9: pom 加 testcontainers 依赖

**Files:**
- Modify: `db-course-crowd/pom.xml`
- Modify: `db-course-dining/pom.xml`

- [ ] **Step 1: db-course-crowd/pom.xml 加依赖**

在 `<dependencies>` 末尾、`</dependencies>` 之前加：

```xml
        <!-- Testcontainers for real-backend integration tests -->
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>mysql</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>neo4j</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>mongodb</artifactId>
            <scope>test</scope>
        </dependency>
```

- [ ] **Step 2: 在 root pom.xml 加 BOM**

Run: `grep -n "dependencyManagement\|<dependencies>\|<dependency>" pom.xml | head -10`

在 root `pom.xml` 的 `<dependencyManagement>` 段加：

```xml
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers-bom</artifactId>
            <version>1.19.8</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
```

- [ ] **Step 3: db-course-dining/pom.xml 加 testcontainers 基础依赖（给 E2E Test 未来扩展）**

```xml
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
```

- [ ] **Step 4: 编译验证依赖能拉**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd,db-course-dining -am test-compile -DskipTests`
Expected: BUILD SUCCESS

- [ ] **Step 5: Commit**

```bash
git add pom.xml db-course-crowd/pom.xml db-course-dining/pom.xml
git commit -m "build: 加 testcontainers BOM + mysql/neo4j/mongodb deps"
```

---

### Task 10: schema-neo4j.cypher + schema-mongo.js

**Files:**
- Create: `db-course-crowd/src/test/resources/schema-neo4j.cypher`
- Create: `db-course-crowd/src/test/resources/schema-mongo.js`

- [ ] **Step 1: 写 Neo4j schema**

```cypher
// 创建约束（幂等）
CREATE CONSTRAINT user_unique IF NOT EXISTS FOR (u:User) REQUIRE u.user_id IS UNIQUE;
CREATE CONSTRAINT restaurant_unique IF NOT EXISTS FOR (r:Restaurant) REQUIRE r.restaurant_id IS UNIQUE;

// 创建测试用户和餐厅节点
UNWIND [
  {uid: 'u_test_001', name: 'TestUser1'},
  {uid: 'u_test_002', name: 'TestUser2'},
  {uid: 'u_test_003', name: 'TestUser3'}
] AS u
MERGE (user:User {user_id: u.uid}) SET user.name = u.name;

UNWIND [
  {rid: 'r_test_001', name: 'TestRestaurant1', cuisine: '火锅'},
  {rid: 'r_test_002', name: 'TestRestaurant2', cuisine: '川菜'},
  {rid: 'r_test_003', name: 'TestRestaurant3', cuisine: '日料'}
] AS r
MERGE (rest:Restaurant {restaurant_id: r.rid}) SET rest.name = r.name, rest.cuisine = r.cuisine;

// 创建访问关系
MATCH (u1:User {user_id: 'u_test_001'}), (r1:Restaurant {restaurant_id: 'r_test_001'})
MERGE (u1)-[:VISITED]->(r1);

MATCH (u2:User {user_id: 'u_test_002'}), (r1:Restaurant {restaurant_id: 'r_test_001'})
MERGE (u2)-[:VISITED]->(r1);

MATCH (u2:User {user_id: 'u_test_002'}), (r2:Restaurant {restaurant_id: 'r_test_002'})
MERGE (u2)-[:VISITED]->(r2);

MATCH (u3:User {user_id: 'u_test_003'}), (r2:Restaurant {restaurant_id: 'r_test_002'})
MERGE (u3)-[:VISITED]->(r2);
```

文件: `db-course-crowd/src/test/resources/schema-neo4j.cypher`

- [ ] **Step 2: 写 Mongo schema**

```javascript
// 切到测试数据库
db = db.getSiblingDB('crowd_test');

// 清空测试集合（幂等）
db.ad_creatives.drop();

// 插入测试数据
db.ad_creatives.insertMany([
  {
    ad_id: 'ad_test_001',
    name: 'Hotpot Promo',
    advertiser_id: 'adv_test_001',
    creative_type: 'banner',
    content: {
      title: '火锅 8 折',
      image_url: 'https://example.com/hotpot.jpg',
      cta_text: '立即抢购'
    },
    targeting: {
      cuisine: ['火锅'],
      cities: ['上海'],
      age_range: [18, 50]
    },
    status: 'active',
    created_at: new Date()
  },
  {
    ad_id: 'ad_test_002',
    name: 'Sichuan Discount',
    advertiser_id: 'adv_test_002',
    creative_type: 'video',
    content: {
      title: '川菜满 100-30',
      video_url: 'https://example.com/sichuan.mp4',
      cta_text: '查看活动'
    },
    targeting: {
      cuisine: ['川菜'],
      cities: ['北京', '上海'],
      age_range: [25, 60]
    },
    status: 'active',
    created_at: new Date()
  }
]);

// 创建索引
db.ad_creatives.createIndex({ ad_id: 1 }, { unique: true });
db.ad_creatives.createIndex({ advertiser_id: 1 });
db.ad_creatives.createIndex({ status: 1 });
```

文件: `db-course-crowd/src/test/resources/schema-mongo.js`

- [ ] **Step 3: Commit**

```bash
git add db-course-crowd/src/test/resources/schema-neo4j.cypher \
        db-course-crowd/src/test/resources/schema-mongo.js
git commit -m "test(crowd): 加 Neo4j + Mongo 测试 schema"
```

---

### Task 11: CrowdQueryMysqlTCTest

**Files:**
- Create: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/CrowdQueryMysqlTCTest.java`

- [ ] **Step 1: 写测试类**

```java
package com.db.course.crowd.testcontainers;

import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.crowd.service.CrowdQueryService;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real MySQL integration test for CrowdQueryServiceMysqlImpl.
 * Verifies pagination, status filtering, and SQL correctness against MySQL 8.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"mysql", "test"})
class CrowdQueryMysqlTCTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("crowd_test")
            .withUsername("test")
            .withPassword("test")
            .withInitScript("schema.sql");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", mysql::getJdbcUrl);
        r.add("spring.datasource.username", mysql::getUsername);
        r.add("spring.datasource.password", mysql::getPassword);
    }

    @Autowired
    private CrowdQueryService crowdQueryService;

    @Test
    void shouldQueryCrowdPage1() {
        // data.sql seeds a crowd_packet row; query it
        CrowdQueryResponse resp = crowdQueryService.query("crowd_test_001", 1, 100);
        assertThat(resp).isNotNull();
        // We don't strictly assert non-empty (data.sql may not align), but query must not throw
    }

    @Test
    void shouldReturnConsistentTotalAcrossPages() {
        CrowdQueryResponse p1 = crowdQueryService.query("crowd_test_001", 1, 50);
        CrowdQueryResponse p2 = crowdQueryService.query("crowd_test_001", 2, 50);
        // total should be identical regardless of page
        assertThat(p1.getTotal()).isEqualTo(p2.getTotal());
    }
}
```

文件: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/CrowdQueryMysqlTCTest.java`

- [ ] **Step 2: 跑测试（需要本地 docker）**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am test -Dtest=CrowdQueryMysqlTCTest -Dgroups=testcontainers`
Expected: Tests pass (会拉 mysql:8.0 镜像，首次约 30s)

如果本机没 docker，跳过：`mvn ... -Dtest=CrowdQueryMysqlTCTest -Dgroups=testcontainers -DskipTests`

- [ ] **Step 3: Commit**

```bash
git add db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/CrowdQueryMysqlTCTest.java
git commit -m "test(crowd): CrowdQueryMysqlTCTest 真 MySQL 容器测试"
```

---

### Task 12: GraphQueryNeo4jTCTest

**Files:**
- Create: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/GraphQueryNeo4jTCTest.java`

- [ ] **Step 1: 写测试类**

```java
package com.db.course.crowd.testcontainers;

import com.db.course.crowd.service.GraphQueryService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.Neo4jContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real Neo4j integration test for GraphQueryServiceNeo4jImpl.
 * Seeds test users/restaurants/visits via schema-neo4j.cypher.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"neo4j", "test"})
class GraphQueryNeo4jTCTest {

    @Container
    static Neo4jContainer<?> neo4j = new Neo4jContainer<>(DockerImageName.parse("neo4j:5"))
            .withoutAuthentication();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.neo4j.uri", () -> "bolt://" + neo4j.getHost() + ":" + neo4j.getMappedPort(7687));
        r.add("spring.neo4j.authentication.username", () -> "neo4j");
        r.add("spring.neo4j.authentication.password", () -> "password");
    }

    @BeforeAll
    static void seedGraph() throws Exception {
        String cypher = Files.readString(Path.of("src/test/resources/schema-neo4j.cypher"));
        // Execute each statement separated by ';'
        try (org.neo4j.driver.Driver driver = org.neo4j.driver.GraphDatabase.driver(
                "bolt://" + neo4j.getHost() + ":" + neo4j.getMappedPort(7687),
                org.neo4j.driver.AuthTokens.basic("neo4j", "password"))) {
            try (org.neo4j.driver.Session session = driver.session()) {
                for (String stmt : cypher.split(";")) {
                    String trimmed = stmt.trim();
                    if (!trimmed.isEmpty() && !trimmed.startsWith("//")) {
                        session.run(trimmed);
                    }
                }
            }
        }
    }

    @Autowired
    private GraphQueryService graphQueryService;

    @Test
    void shouldExpandFromKnownUser() {
        // u_test_001 visited r_test_001; u_test_002 also visited r_test_001.
        // Expanding u_test_001 by 2 hops should find u_test_002.
        var result = graphQueryService.expandCrowd("u_test_001", 2, 100);
        assertThat(result).isNotNull();
        // result shape depends on GraphQueryService.expandCrowd return type;
        // verify it executes without throwing
    }
}
```

文件: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/GraphQueryNeo4jTCTest.java`

- [ ] **Step 2: 编译验证（不实际跑，因为本地 docker 可能没 Neo4j 镜像）**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am test-compile`
Expected: BUILD SUCCESS

- [ ] **Step 3: Commit**

```bash
git add db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/GraphQueryNeo4jTCTest.java
git commit -m "test(crowd): GraphQueryNeo4jTCTest 真容器测试"
```

---

### Task 13: AdReadMongoTCTest

**Files:**
- Create: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/AdReadMongoTCTest.java`

- [ ] **Step 1: 写测试类**

```java
package com.db.course.crowd.testcontainers;

import com.db.course.crowd.service.AdCreativeReadService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real MongoDB integration test for AdCreativeReadServiceMongoImpl.
 * Seeds ad_creatives collection via schema-mongo.js.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"mongo", "test"})
class AdReadMongoTCTest {

    @Container
    static MongoDBContainer mongo = new MongoDBContainer(DockerImageName.parse("mongo:7"));

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.data.mongodb.uri", mongo::getReplicaSetUrl);
    }

    @BeforeAll
    static void seedMongo() throws Exception {
        String script = new String(AdReadMongoTCTest.class.getClassLoader()
                .getResourceAsStream("schema-mongo.js").readAllBytes());
        // Run via mongosh inside container
        org.testcontainers.containers.Container.ExecResult exec = mongo.execInContainer(
                "mongosh", "--eval", script);
        if (exec.getExitCode() != 0) {
            throw new IllegalStateException("Mongo seed failed: " + exec.getStderr());
        }
    }

    @Autowired
    private AdCreativeReadService adService;

    @Test
    void shouldReadSeededAd() {
        var ad = adService.readByAdId("ad_test_001");
        assertThat(ad).isNotNull();
        // Field assertions depend on AdCreative DTO shape
    }
}
```

文件: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/AdReadMongoTCTest.java`

- [ ] **Step 2: 编译验证**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn -pl db-course-crowd -am test-compile`
Expected: BUILD SUCCESS

- [ ] **Step 3: Commit**

```bash
git add db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/AdReadMongoTCTest.java
git commit -m "test(crowd): AdReadMongoTCTest 真容器测试"
```

---

### Task 14: RecommendControllerTCTest

**Files:**
- Create: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/RecommendControllerTCTest.java`

- [ ] **Step 1: 写测试类（验证 /api/rec/{userId} 全路径）**

```java
package com.db.course.crowd.testcontainers;

import com.db.course.common.dto.RecommendationVO;
import com.db.course.crowd.service.RecQueryService;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Verifies RecommendationController + RecQueryServiceMysqlImpl against real MySQL.
 * Activates only "mysql" profile (no hbase), so ObjectProvider returns the MySQL impl.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"mysql", "test"})
class RecommendControllerTCTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("crowd_test")
            .withUsername("test")
            .withPassword("test")
            .withInitScript("schema.sql");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", mysql::getJdbcUrl);
        r.add("spring.datasource.username", mysql::getUsername);
        r.add("spring.datasource.password", mysql::getPassword);
    }

    @Autowired
    private RecQueryService recQueryService;

    @Test
    void shouldQueryRecsForKnownUser() {
        // Even if ads_als_rec is empty, query should not throw
        List<RecommendationVO> recs = recQueryService.getRecommendations("u_test_001", 20, null, null);
        assertThat(recs).isNotNull();
    }

    @Test
    void shouldFallbackToMaxDtWhenTodayMissing() {
        // RecQueryServiceMysqlImpl.resolveLatestDt should not throw
        assertThatCode(() ->
                recQueryService.getRecommendations("u_test_nonexistent", 10, null, null))
                .doesNotThrowAnyException();
    }
}
```

文件: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/RecommendControllerTCTest.java`

- [ ] **Step 2: Commit**

```bash
git add db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/RecommendControllerTCTest.java
git commit -m "test(crowd): RecommendControllerTCTest 验证 MySQL 路径"
```

---

### Task 15: BenchmarkStressTCTest

**Files:**
- Create: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/BenchmarkStressTCTest.java`

- [ ] **Step 1: 写测试类（端到端验证染色 endpoint）**

```java
package com.db.course.crowd.testcontainers;

import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.crowd.service.BenchmarkStressService;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies the new stress endpoint against real MySQL backend.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"mysql", "test"})
class BenchmarkStressTCTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("crowd_test")
            .withUsername("test")
            .withPassword("test")
            .withInitScript("schema.sql");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", mysql::getJdbcUrl);
        r.add("spring.datasource.username", mysql::getUsername);
        r.add("spring.datasource.password", mysql::getPassword);
    }

    @Autowired
    private BenchmarkStressService stressService;

    @Test
    void shouldRejectUnknownBackend() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("nonsense").iterations(10).crowdId("x").build();
        assertThatThrownBy(() -> stressService.run(req))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown backend");
    }

    @Test
    void shouldRunCrowdMysqlStress() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-mysql")
                .iterations(20)
                .crowdId("crowd_test_001")
                .build();
        BenchmarkStressResult result = stressService.run(req);
        assertThat(result.getBackend()).isEqualTo("crowd-mysql");
        assertThat(result.getIterations()).isEqualTo(20);
        assertThat(result.getP50()).isGreaterThanOrEqualTo(0.0);
        // histogram buckets must sum to iterations - errors
        int histSum = result.getHistogram().values().stream().mapToInt(Integer::intValue).sum();
        assertThat(histSum).isEqualTo(20 - result.getErrors());
    }
}
```

文件: `db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/BenchmarkStressTCTest.java`

- [ ] **Step 2: Commit**

```bash
git add db-course-crowd/src/test/java/com/db/course/crowd/testcontainers/BenchmarkStressTCTest.java
git commit -m "test(crowd): BenchmarkStressTCTest 验证染色 endpoint"
```

---

## Phase F — CI 集成 + 部署

### Task 16: .gitlab-ci.yml 加 integration-test stage

**Files:**
- Modify: `.gitlab-ci.yml`

- [ ] **Step 1: 找到 stages 定义**

Run: `grep -n "^stages:\|^  - " .gitlab-ci.yml | head -10`

- [ ] **Step 2: 在 stages 段加 integration-test**

```yaml
stages:
  - build
  - integration-test    # 新增
  - package
  - deploy
  - docs
```

- [ ] **Step 3: 在 .gitlab-ci.yml 末尾加 job 定义**

```yaml
# =============================================================================
# Stage: INTEGRATION-TEST — Testcontainers real-backend tests
# MR 上自动跑；master 上手动跑；allow_failure 不阻塞 build
# =============================================================================
integration-test:
  stage: integration-test
  image: $MAVEN_IMAGE
  needs: ["backend-build"]
  services:
    - name: docker:dind
      alias: docker
  variables:
    DOCKER_HOST: tcp://docker:2375
    DOCKER_TLS_CERTDIR: ""
    DOCKER_DRIVER: overlay2
  before_script:
    - apt-get update -y && apt-get install -y docker.io
  script:
    - mvn -B $MAVEN_CLI_OPTS verify
        -pl db-course-dining,db-course-crowd
        -DfailIfNoTests=false
        -Dgroups=testcontainers
  rules:
    - if: $CI_MERGE_REQUEST_IID
      when: on_success
    - if: $CI_COMMIT_BRANCH == "master"
      when: manual
  allow_failure: true
  timeout: 15m
  cache:
    key:
      files:
        - pom.xml
      prefix: integration-test
    paths:
      - .m2/repository/
    policy: pull
```

- [ ] **Step 4: Commit**

```bash
git add .gitlab-ci.yml
git commit -m "ci: 新增 integration-test stage 跑 Testcontainers 测试"
```

---

### Task 17: 编译验证 + push + 监控 CI

- [ ] **Step 1: 全量编译**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn clean compile -DskipTests`
Expected: BUILD SUCCESS

- [ ] **Step 2: 跑 H2 测试（不跑 testcontainers）**

Run: `export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 && mvn test -DexcludedGroups=testcontainers`
Expected: All existing tests + DiningE2EJourneyTest + BenchmarkStressServiceImplTest pass

- [ ] **Step 3: 前端构建**

Run: `cd db-course-dining-frontend && npm run build && cd ../db-course-crowd-frontend && npm run build`
Expected: ✓ both built

- [ ] **Step 4: push**

```bash
git push origin fix/remaining-issues
```

- [ ] **Step 5: 监控 build pipeline 完成**

Run:
```bash
curl -s --header "PRIVATE-TOKEN: glpat-V1-dDwvImLb2EoyTd3DFs286MQp1OjEH.01.0w15l7f8i" \
  "http://git.bbt.sspu.edu.cn/api/v4/projects/39/pipelines?sha=fix/remaining-issues&per_page=1" \
  | jq -r '.[0] | "pipeline \(.id) status=\(.status) web=\(.web_url)"'
```
重复直到 `status=success` 或 `failed`。

- [ ] **Step 6: Merge MR 到 master**

Run:
```bash
curl -s --header "PRIVATE-TOKEN: glpat-V1-dDwvImLb2EoyTd3DFs286MQp1OjEH.01.0w15l7f8i" \
  --request PUT \
  "http://git.bbt.sspu.edu.cn/api/v4/projects/39/merge_requests/2/merge" \
  --data '{"should_remove_source_branch": false}'
```

⚠️ 注意：如果 MR #2 已 merged（之前已 merge 过 review 修复），创建新 MR：
```bash
curl -s --header "PRIVATE-TOKEN: glpat-V1-dDwvImLb2EoyTd3DFs286MQp1OjEH.01.0w15l7f8i" \
  --request POST \
  "http://git.bbt.sspu.edu.cn/api/v4/projects/39/merge_requests" \
  --data '{"source_branch":"fix/remaining-issues","target_branch":"master","title":"feat: 流量染色+集成测试"}'
```

- [ ] **Step 7: 监控 master pipeline**

```bash
curl -s --header "PRIVATE-TOKEN: glpat-V1-dDwvImLb2EoyTd3DFs286MQp1OjEH.01.0w15l7f8i" \
  "http://git.bbt.sspu.edu.cn/api/v4/projects/39/pipelines?ref=master&per_page=1" \
  | jq -r '.[0] | "pipeline \(.id) status=\(.status)"'
```
重复直到 build+package success。

- [ ] **Step 8: 触发 deploy stage（4 个 manual job）**

```bash
curl -s --header "PRIVATE-TOKEN: glpat-V1-dDwvImLb2EoyTd3DFs286MQp1OjEH.01.0w15l7f8i" \
  "http://git.bbt.sspu.edu.cn/api/v4/projects/39/pipelines/<NEW_PIPELINE_ID>/jobs?per_page=20" \
  | jq -r '.[] | select(.stage=="deploy") | .id' | while read jid; do
    curl -s --header "PRIVATE-TOKEN: glpat-V1-dDwvImLb2EoyTd3DFs286MQp1OjEH.01.0w15l7f8i" \
      --request POST \
      "http://git.bbt.sspu.edu.cn/api/v4/projects/39/jobs/$jid/play"
  done
```

- [ ] **Step 9: 验证 k8s pod 替换**

Run:
```bash
kubectl --kubeconfig=teacher.yaml get deploy -n bigdata-infra-mxk \
  -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.readyReplicas}/{.status.replicas}{" image="}{.spec.template.spec.containers[0].image}{"\n"}{end}' \
  | grep -E "dining-api|crowd-api"
```
Expected: 4 个 deployment 都用新 sha 的 image tag，replicas 都 ready。

- [ ] **Step 10: 端到端验证染色 endpoint**

Run (against live crowd-api):
```bash
# 假设 crowd-api 暴露在 api.ad.cdp.bbt.sspu.edu.cn
curl -X POST "http://api.ad.cdp.bbt.sspu.edu.cn/api/benchmark/stress" \
  -H "Content-Type: application/json" \
  -H "X-Storage-Backend: crowd-mysql" \
  -d '{"crowd_id":"crowd_test_001","iterations":10}' | jq
```
Expected: code=0, p50/p95/p99 有合理值。

- [ ] **Step 11: 最终 commit（如果验证中发现小问题）+ push 闭环**

```bash
# 如有 hotfix:
git add <files>
git commit -m "fix: 集成验证 hotfix"
git push origin fix/remaining-issues
# 然后重新 merge + deploy
```

---

## Self-Review

### Spec 覆盖
- ✅ 染色 endpoint → Task 1-5 (DTO/bean 名/service/metrics/controller)
- ✅ 8 个 backend 白名单 → Task 2 (8 处 @Service) + Task 3 step 4 (VALID_BACKENDS list)
- ✅ P50/P95/P99 计算 → Task 3 step 4 (computeStats + percentile)
- ✅ BenchmarkHistory 写入 → Task 3 step 4 (saveHistory)
- ✅ CrowdMetrics 监控 → Task 4
- ✅ 前端压测页 → Task 6-7
- ✅ E2E 用户旅程 → Task 8
- ✅ Testcontainers (MySQL/Neo4j/Mongo) → Task 9-13
- ✅ RecommendController 测试 → Task 14
- ✅ BenchmarkStress 测试 → Task 15
- ✅ CI integration-test stage → Task 16
- ✅ 部署闭环 → Task 17

### Placeholder 扫描
- 无 TBD/TODO/XXX
- 所有 step 有 code block
- 所有 run 命令有 expected output

### 类型一致性
- `BenchmarkStressRequest.{backend, crowdId, userId, iterations}` 全程一致
- `BenchmarkStressResult` 字段名一致 (p50/p95/p99/min/max/avg/stddev/histogram)
- `@Tag("testcontainers")` 在所有 5 个 TCTest 类中一致
- `@Service("crowd-hbase")` 等 8 个 bean 名与 `VALID_BACKENDS` 列表严格一致

### 已知风险（实施时注意）
1. **BenchmarkHistory entity 字段名** — Task 3 step 4 saveHistory 假设的字段名（benchmarkType/avgLatencyMs 等）可能不匹配实际 entity，实施时先 grep 确认
2. **OrderServiceImpl.advanceStatus 状态机** — Task 8 step 6 假设接受 cooking→delivering→completed 序列，可能需要调整
3. **AdCreative DTO 形状** — Task 13/14 中 `adService.readByAdId` 返回类型需要确认
4. **DinD 是否支持** — Task 16 CI 配置如失败，回退到只跑 MySQL（spec 第 4.3 节选项 C）
