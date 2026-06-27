# 后端核心实现计划（Plan 1: common + dining-api + crowd-api）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把"按请求 header / 学生默认在后端应用层路由到不同存储实现"的机制落到 common + dining-api + crowd-api 三个模块，为前端（Plan 2）和压测（Plan 3）提供可调用的后端。

**Architecture:** 应用层路由。`StorageContext`(ThreadLocal) 持当前请求各维度值；拦截器读 header（缺失查 Redis 默认）；每个 service 接口有一个 `Router`，注入全部 impl，按 `@StorageBackend` 注解值选。dining-api 单实例双 impl（缓存/无缓存），crowd-api 从多实例 `@Profile` 改为单实例全装配。nginx 不参与路由（Plan 3 处理）。

**Tech Stack:** Java 17 / Spring Boot 3.2 / MyBatis / Redis (Lettuce) / HBase / Neo4j / Mongo / JUnit 5 / H2 / Mockito。JDK21 编译（`export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64`）。

## Global Constraints

（摘自 spec §9，每个任务隐含遵守）
1. 路由决策只在应用层；nginx 不做 header 分流、不引入 lua。
2. dining 维度（`X-Dining-Cache`）公共，不带 studentId；crowd/graph/ad 维度按学生隔离（`X-Student-Id`）。
3. 两套默认并存：公共 `storage:default:{dim}` + 按学生 `storage:default:{sid}:{dim}`。
4. dining-api 只透传 crowd header，不消费；crowd header 唯一消费方是 crowd-api。
5. Router 选 impl 优先级：请求具体值 header > 学生默认 > 公共默认。

命名约定（spec §3）：header `X-Dining-Cache`(cached/nocached)、`X-Crowd-Backend`(hbase/mysql)、`X-Graph-Backend`(neo4j/mysql-graph)、`X-Ad-Backend`(mongo/mysql-json)、`X-Student-Id`。Redis key 前缀 `storage:default:`。初始默认：dining=cached、crowd=hbase、graph=neo4j、ad=mongo。

## File Structure

**db-course-common（共享基础）**
- Modify: `common/config/StorageContext.java` —— 扩展为持有 diningCache + crowdBackend + graphBackend + adBackend + studentId
- Create: `common/config/BackendRouter.java` —— 抽象路由基类，按 `@StorageBackend` 注解从注入的 impl 列表里选
- 已存在复用: `common/annotation/StorageBackend.java`（不改）

**db-course-dining**
- Modify: `dining/interceptor/StorageContextInterceptor.java` —— 读 X-Dining-Cache + Redis 公共默认
- Create: `dining/service/impl/cache/MenuServiceCacheImpl.java`、`dining/service/impl/scan/MenuServiceScanImpl.java`、`dining/service/impl/MenuServiceRouter.java`（Menu/Restaurant/HomePage 各一套）
- Modify: `dining/service/impl/RestaurantServiceImpl.java` —— 拆分 + restTemplate 透传 crowd header
- Create: `dining/controller/AdminController.java` —— `/admin/storage-default`（公共 dining 维度）
- Create: `dining/config/DefaultBackendService.java` —— Redis 默认读写

**db-course-crowd**
- Modify: 4 个 service 的所有 impl —— 去 `@Profile`，改/补 `@StorageBackend`
- Modify: `crowd/config/{HBaseConfig,MongoConfig,Neo4jConfig}.java` —— 去 `@ConditionalOnProperty`
- Modify: `crowd/interceptor/StorageBenchmarkInterceptor.java` —— 读 header + studentId
- Create: 每个 service 一个 Router（`CrowdQueryRouter` 等）
- Create: `crowd/controller/AdminController.java` —— `/admin/storage-default`（公共 + 按学生）
- Create: `crowd/config/DefaultBackendService.java`
- Modify: `crowd/src/main/resources/application*.yml` —— 单实例连所有存储

---

## Task 1: common — 扩展 StorageContext + 新建 BackendRouter 基类

**Files:**
- Modify: `db-course-common/src/main/java/com/db/course/common/config/StorageContext.java`
- Create: `db-course-common/src/main/java/com/db/course/common/config/BackendRouter.java`
- Test: `db-course-common/src/test/java/com/db/course/common/config/BackendRouterTest.java`

**Interfaces:**
- Consumes: `common/annotation/StorageBackend.java`（已存在，`String value()`）
- Produces: `StorageContext` 新增静态方法 `setDiningCache/getDiningCache/setCrowdBackend/getCrowdBackend/setGraphBackend/getGraphBackend/setAdBackend/getAdBackend/setStudentId/getStudentId`；`BackendRouter<T>` 抽象类（构造取 `List<T> impls` + `String defaultBackend`，`protected T select(String backend)`）

- [ ] **Step 1: 写失败测试**

```java
// BackendRouterTest.java
package com.db.course.common.config;

import com.db.course.common.annotation.StorageBackend;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertSame;

class BackendRouterTest {

    interface Demo {}
    @StorageBackend("a") static class ImplA implements Demo {}
    @StorageBackend("b") static class ImplB implements Demo {}
    static class NoAnnotation implements Demo {}   // Router 自己无注解，应被排除

    @Test
    void selectByBackendValue() {
        ImplA a = new ImplA(); ImplB b = new ImplB();
        BackendRouter<Demo> router = new BackendRouter<>(List.of(a, b, new NoAnnotation()), "a") {};
        assertSame(a, router.select("a"));
        assertSame(b, router.select("b"));
    }

    @Test
    void fallsBackToDefaultWhenUnknown() {
        ImplA a = new ImplA(); ImplB b = new ImplB();
        BackendRouter<Demo> router = new BackendRouter<>(List.of(a, b), "a") {};
        assertSame(a, router.select("zzz"));   // 未知值回落默认 a
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `mvn test -pl db-course-common -Dtest=BackendRouterTest`
Expected: FAIL（`BackendRouter` 不存在，编译失败）

- [ ] **Step 3: 扩展 StorageContext**

在 `StorageContext.java` 现有 `BACKEND_HOLDER` 之后增加 5 个 ThreadLocal + 读写方法。完整替换类体（保留原 backend + timer 逻辑）：

```java
package com.db.course.common.config;

public final class StorageContext {

    private static final ThreadLocal<String> BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<Long> START_TIME_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> DINING_CACHE_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> CROWD_BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> GRAPH_BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> AD_BACKEND_HOLDER = new ThreadLocal<>();
    private static final ThreadLocal<String> STUDENT_ID_HOLDER = new ThreadLocal<>();

    private StorageContext() {}

    // ===== 原 backend / timer（保留，crowd benchmark 仍用） =====
    public static void setBackend(String backend) { BACKEND_HOLDER.set(backend); }
    public static String getBackend() { return BACKEND_HOLDER.get(); }
    public static void startTimer() { START_TIME_HOLDER.set(System.nanoTime()); }
    public static long stopTimer() {
        Long s = START_TIME_HOLDER.get();
        if (s == null) return -1L;
        long el = (System.nanoTime() - s) / 1_000_000L;
        START_TIME_HOLDER.remove();
        return el;
    }
    public static long peekElapsed() {
        Long s = START_TIME_HOLDER.get();
        return s == null ? -1L : (System.nanoTime() - s) / 1_000_000L;
    }

    // ===== 新维度 =====
    public static void setDiningCache(String v) { DINING_CACHE_HOLDER.set(v); }
    public static String getDiningCache() { return DINING_CACHE_HOLDER.get(); }
    public static void setCrowdBackend(String v) { CROWD_BACKEND_HOLDER.set(v); }
    public static String getCrowdBackend() { return CROWD_BACKEND_HOLDER.get(); }
    public static void setGraphBackend(String v) { GRAPH_BACKEND_HOLDER.set(v); }
    public static String getGraphBackend() { return GRAPH_BACKEND_HOLDER.get(); }
    public static void setAdBackend(String v) { AD_BACKEND_HOLDER.set(v); }
    public static String getAdBackend() { return AD_BACKEND_HOLDER.get(); }
    public static void setStudentId(String v) { STUDENT_ID_HOLDER.set(v); }
    public static String getStudentId() { return STUDENT_ID_HOLDER.get(); }

    public static void clear() {
        BACKEND_HOLDER.remove(); START_TIME_HOLDER.remove();
        DINING_CACHE_HOLDER.remove(); CROWD_BACKEND_HOLDER.remove();
        GRAPH_BACKEND_HOLDER.remove(); AD_BACKEND_HOLDER.remove();
        STUDENT_ID_HOLDER.remove();
    }
}
```

- [ ] **Step 4: 新建 BackendRouter**

```java
package com.db.course.common.config;

import com.db.course.common.annotation.StorageBackend;
import org.springframework.core.annotation.AnnotationUtils;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 抽象路由基类：从注入的全部 impl 中，按 @StorageBackend 注解值选出当前后端对应的实现。
 * Router 子类自身不标注 @StorageBackend，因此不会被选入 implsByBackend（避免自循环）。
 * select(backend) 找不到时回落 defaultBackend。
 */
public abstract class BackendRouter<T> {

    private final Map<String, T> implsByBackend;
    private final String defaultBackend;

    protected BackendRouter(List<T> impls, String defaultBackend) {
        this.defaultBackend = defaultBackend;
        this.implsByBackend = impls.stream()
                .filter(i -> AnnotationUtils.findAnnotation(i.getClass(), StorageBackend.class) != null)
                .collect(Collectors.toMap(
                        i -> AnnotationUtils.findAnnotation(i.getClass(), StorageBackend.class).value(),
                        Function.identity()));
    }

    protected T select(String backend) {
        if (backend != null && implsByBackend.containsKey(backend)) {
            return implsByBackend.get(backend);
        }
        return implsByBackend.get(defaultBackend);
    }
}
```

- [ ] **Step 5: 跑测试确认通过**

Run: `mvn test -pl db-course-common -Dtest=BackendRouterTest`
Expected: PASS（2 tests）

- [ ] **Step 6: 提交**

```bash
git add db-course-common/src/main/java/com/db/course/common/config/StorageContext.java \
        db-course-common/src/main/java/com/db/course/common/config/BackendRouter.java \
        db-course-common/src/test/java/com/db/course/common/config/BackendRouterTest.java
git commit -m "feat(common): StorageContext 扩展多维度 + BackendRouter 路由基类" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 2: dining-api — DefaultBackendService（Redis 默认读写）+ AdminController（公共 dining 维度）

**Files:**
- Create: `db-course-dining/src/main/java/com/db/course/dining/config/DefaultBackendService.java`
- Create: `db-course-dining/src/main/java/com/db/course/dining/controller/AdminController.java`
- Test: `db-course-dining/src/test/java/com/db/course/dining/config/DefaultBackendServiceTest.java`

**Interfaces:**
- Consumes: `StringRedisTemplate`（dining 已有 RedisConfig 提供；若无，本任务在 RedisConfig 补 bean）
- Produces: `DefaultBackendService.getPublic(String dim)` / `.setPublic(String dim, String val)`；`GET/POST /admin/storage-default`

- [ ] **Step 1: 确认 dining 有 StringRedisTemplate bean**

Run: `grep -rn "StringRedisTemplate" db-course-dining/src/main/java`
- 若有 → 直接用。若无 → 在 `dining/config/RedisConfig.java` 加 `@Bean public StringRedisTemplate stringRedisTemplate(RedisConnectionFactory f){return new StringRedisTemplate(f);}`（Spring Boot 默认 RedisConnectionFactory 已自动配置）。

- [ ] **Step 2: 写失败测试**

```java
// DefaultBackendServiceTest.java
package com.db.course.dining.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import java.time.Duration;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
class DefaultBackendServiceTest {
    @Mock StringRedisTemplate redis;
    @Mock ValueOperations<String,String> ops;
    @InjectMocks DefaultBackendService svc;

    @BeforeEach void setup() { when(redis.opsForValue()).thenReturn(ops); }

    @Test void getPublic_returnsValue() {
        when(ops.get("storage:default:dining")).thenReturn("nocached");
        assertEquals("nocached", svc.getPublic("dining"));
    }
    @Test void getPublic_nullFallsBack() {
        when(ops.get("storage:default:dining")).thenReturn(null);
        assertEquals("cached", svc.getPublic("dining"));   // 默认 cached
    }
    @Test void setPublic_writes() {
        svc.setPublic("dining", "nocached");
        verify(ops).set(eq("storage:default:dining"), eq("nocached"), any(Duration.class));
    }
}
```

- [ ] **Step 3: 跑测试确认失败**

Run: `mvn test -pl db-course-dining -Dtest=DefaultBackendServiceTest`
Expected: FAIL（类不存在）

- [ ] **Step 4: 实现 DefaultBackendService**

```java
package com.db.course.dining.config;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class DefaultBackendService {
    private final StringRedisTemplate redis;
    private static final Duration TTL = Duration.ofDays(30);
    private static final Map<String,String> DEFAULTS = Map.of(
            "dining", "cached", "crowd", "hbase", "graph", "neo4j", "ad", "mongo");

    public String getPublic(String dim) {
        String v = redis.opsForValue().get("storage:default:" + dim);
        return v != null ? v : DEFAULTS.getOrDefault(dim, "cached");
    }
    public void setPublic(String dim, String val) {
        redis.opsForValue().set("storage:default:" + dim, val, TTL);
    }
}
```

- [ ] **Step 5: 实现 AdminController（公共 dining 维度）**

```java
package com.db.course.dining.controller;

import com.db.course.common.dto.ApiResponse;   // 复用现有统一响应
import com.db.course.dining.config.DefaultBackendService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import java.util.Map;

@RestController
@RequestMapping("/admin")
@RequiredArgsConstructor
public class AdminController {
    private final DefaultBackendService defaults;

    @GetMapping("/storage-default")
    public ApiResponse<Map<String,String>> get() {
        return ApiResponse.success(Map.of("dining", defaults.getPublic("dining")));
    }
    @PostMapping("/storage-default")
    public ApiResponse<Map<String,String>> set(@RequestBody Map<String,String> body) {
        if (body.containsKey("dining")) defaults.setPublic("dining", body.get("dining"));
        return ApiResponse.success(Map.of("dining", defaults.getPublic("dining")));
    }
}
```
> 若 `ApiResponse.success(...)` 签名与 common 里不同，按 `db-course-common` 现有 `ApiResponse` 工厂方法调整（grep `ApiResponse` 在 dining 现有 controller 找用法）。

- [ ] **Step 6: 跑测试确认通过**

Run: `mvn test -pl db-course-dining -Dtest=DefaultBackendServiceTest`
Expected: PASS

- [ ] **Step 7: 提交**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/config/DefaultBackendService.java \
        db-course-dining/src/main/java/com/db/course/dining/controller/AdminController.java \
        db-course-dining/src/test/java/com/db/course/dining/config/DefaultBackendServiceTest.java
git commit -m "feat(dining): DefaultBackendService + /admin/storage-default 公共 dining 维度" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 3: dining-api — StorageContextInterceptor 改读 X-Dining-Cache + Redis 公共默认

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/interceptor/StorageContextInterceptor.java`
- Test: `db-course-dining/src/test/java/com/db/course/dining/interceptor/StorageContextInterceptorTest.java`

**Interfaces:**
- Consumes: `DefaultBackendService.getPublic("dining")`（Task 2）
- Produces: 每个请求 `StorageContext.getDiningCache()` 被正确设置

- [ ] **Step 1: 写失败测试**

```java
package com.db.course.dining.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.dining.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class StorageContextInterceptorTest {
    @Mock DefaultBackendService defaults;
    @Mock HttpServletRequest req;
    @Mock HttpServletResponse resp;
    StorageContextInterceptor ic;

    @BeforeEach void setup() { ic = new StorageContextInterceptor(defaults); }
    @AfterEach void clear() { StorageContext.clear(); }

    @Test void headerWins() {
        when(req.getHeader("X-Dining-Cache")).thenReturn("nocached");
        ic.preHandle(req, resp, new Object());
        assertEquals("nocached", StorageContext.getDiningCache());
    }
    @Test void missingHeaderFallsBackToDefault() {
        when(req.getHeader("X-Dining-Cache")).thenReturn(null);
        when(defaults.getPublic("dining")).thenReturn("cached");
        ic.preHandle(req, resp, new Object());
        assertEquals("cached", StorageContext.getDiningCache());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `mvn test -pl db-course-dining -Dtest=StorageContextInterceptorTest`
Expected: FAIL（构造器签名变了）

- [ ] **Step 3: 改造拦截器**

完整替换 `StorageContextInterceptor.java`：

```java
package com.db.course.dining.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.dining.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

@Component
@RequiredArgsConstructor
public class StorageContextInterceptor implements HandlerInterceptor {
    private final DefaultBackendService defaults;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String cache = request.getHeader("X-Dining-Cache");
        if (cache == null || cache.isBlank()) {
            cache = defaults.getPublic("dining");
        }
        StorageContext.setDiningCache(cache);
        StorageContext.startTimer();
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        StorageContext.clear();
    }
}
```
> `WebMvcConfig` 已注册该拦截器到 `/api/**`，无需改。但 `/admin/**` 也需设置 context —— 把 `WebMvcConfig` 的 `addPathPatterns("/api/**")` 改为 `addPathPatterns("/api/**","/admin/**")`。

- [ ] **Step 4: 跑测试确认通过**

Run: `mvn test -pl db-course-dining -Dtest=StorageContextInterceptorTest`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/interceptor/StorageContextInterceptor.java \
        db-course-dining/src/main/java/com/db/course/dining/config/WebMvcConfig.java \
        db-course-dining/src/test/java/com/db/course/dining/interceptor/StorageContextInterceptorTest.java
git commit -m "refactor(dining): 拦截器读 X-Dining-Cache + Redis 公共默认" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 4: dining-api — MenuService 拆 cache/scan 双 impl + Router

**Files:**
- Create: `db-course-dining/src/main/java/com/db/course/dining/service/impl/scan/MenuServiceScanImpl.java`
- Create: `db-course-dining/src/main/java/com/db/course/dining/service/impl/cache/MenuServiceCacheImpl.java`
- Create: `db-course-dining/src/main/java/com/db/course/dining/service/impl/MenuServiceRouter.java`
- Delete: `db-course-dining/src/main/java/com/db/course/dining/service/impl/MenuServiceImpl.java`（内容拆到 ScanImpl）
- Test: `db-course-dining/src/test/java/com/db/course/dining/service/impl/MenuServiceRouterTest.java`

**Interfaces:**
- Consumes: `MenuItemMapper`、`MenuSkuMapper`、`StringRedisTemplate`、`StorageContext.getDiningCache()`、`BackendRouter<MenuService>`
- Produces: 注入 `MenuService` 的 controller（`MenuController`）自动拿到 Router；按 diningCache 分发 cached/nocached

> Controller 现在注入的是 `MenuService` 接口；Router 实现 `MenuService` 并 `@Service`，是唯一被注入的 bean（两个 impl 不再 `@Service` 顶级，改由 Router 持有）。Spring 会把 Router 作为 `MenuService` 注入。

- [ ] **Step 1: 写失败测试（Router 分发）**

```java
package com.db.course.dining.service.impl;

import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.MenuItemDetailVO;   // 路径按实际 vo 包调整
import com.db.course.dining.service.MenuService;
import com.db.course.dining.service.impl.cache.MenuServiceCacheImpl;
import com.db.course.dining.service.impl.scan.MenuServiceScanImpl;
import org.junit.jupiter.api.*;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MenuServiceRouterTest {
    MenuServiceCacheImpl cached = mock(MenuServiceCacheImpl.class);
    MenuServiceScanImpl scan = mock(MenuServiceScanImpl.class);
    MenuServiceRouter router = new MenuServiceRouter(List.of(cached, scan));

    @AfterEach void clear(){ StorageContext.clear(); }

    @Test void routesToCacheWhenCached() {
        StorageContext.setDiningCache("cached");
        when(cached.getHotDishes("sh", 10)).thenReturn(List.of());
        router.getHotDishes("sh", 10);
        verify(cached).getHotDishes("sh", 10);
        verify(scan, never()).getHotDishes(any(), anyInt());
    }
    @Test void routesToScanWhenNocached() {
        StorageContext.setDiningCache("nocached");
        router.getHotDishes("sh", 10);
        verify(scan).getHotDishes("sh", 10);
        verify(cached, never()).getHotDishes(any(), anyInt());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `mvn test -pl db-course-dining -Dtest=MenuServiceRouterTest`
Expected: FAIL（impl 类不存在）

- [ ] **Step 3: 新建 ScanImpl（原 MenuServiceImpl 逻辑搬过来，去 @Service）**

```java
package com.db.course.dining.service.impl.scan;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.entity.MenuItem;
import com.db.course.common.entity.MenuSku;
import com.db.course.dining.mapper.MenuItemMapper;
import com.db.course.dining.mapper.MenuSkuMapper;
import com.db.course.dining.service.MenuService;
import com.db.course.dining.vo.MenuItemDetailVO;
import com.db.course.dining.vo.MenuItemVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import java.util.List;
import java.util.stream.Collectors;

/** 纯 MySQL 实现（无 Redis 缓存）—— nocached 维度。 */
@Slf4j
@Service
@StorageBackend("nocached")
@RequiredArgsConstructor
public class MenuServiceScanImpl implements MenuService {
    private final MenuItemMapper menuItemMapper;
    private final MenuSkuMapper menuSkuMapper;

    @Override public MenuItemDetailVO getDishDetail(String dishId) {
        MenuItem item = menuItemMapper.selectById(dishId);
        if (item == null) return null;
        MenuItemDetailVO vo = new MenuItemDetailVO();
        vo.setDishId(item.getDishId()); vo.setRestaurantId(item.getRestaurantId());
        vo.setName(item.getName()); vo.setImageUrl(item.getImageUrl());
        vo.setPrice(item.getPrice()); vo.setOriginalPrice(item.getOriginalPrice());
        vo.setDescription(item.getDescription()); vo.setTags(item.getTags());
        vo.setTasteTags(item.getTasteTags()); vo.setCuisineTag(item.getCuisineTag());
        vo.setSalesCount(item.getSalesCount()); vo.setLikeCount(item.getLikeCount());
        vo.setIsRecommended(item.getIsRecommended()); vo.setIsAvailable(item.getIsAvailable());
        List<MenuSku> skus = menuSkuMapper.selectByDishId(dishId);
        vo.setSkus(skus.stream().map(s -> new MenuItemDetailVO.SkuVO(
                s.getSkuId(), s.getSpecName(), s.getPriceDelta())).collect(Collectors.toList()));
        return vo;
    }
    @Override public List<MenuItemVO> getHotDishes(String city, int limit) {
        return menuItemMapper.selectHotDishesWithRestaurant(city, limit);
    }
}
```
> 字段设置对照原 `MenuServiceImpl.java:36-58`，确保不遗漏。

- [ ] **Step 4: 新建 CacheImpl（Redis cache-aside 包裹同样逻辑）**

```java
package com.db.course.dining.service.impl.cache;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.entity.MenuItem;
import com.db.course.common.entity.MenuSku;
import com.db.course.dining.mapper.MenuItemMapper;
import com.db.course.dining.mapper.MenuSkuMapper;
import com.db.course.dining.service.MenuService;
import com.db.course.dining.vo.MenuItemDetailVO;
import com.db.course.dining.vo.MenuItemVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;

/** Redis cache-aside 实现 —— cached 维度。 */
@Slf4j
@Service
@StorageBackend("cached")
@RequiredArgsConstructor
public class MenuServiceCacheImpl implements MenuService {
    private final MenuItemMapper menuItemMapper;
    private final MenuSkuMapper menuSkuMapper;
    private final StringRedisTemplate redis;
    private final ObjectMapper json = new ObjectMapper();
    private static final Duration TTL = Duration.ofMinutes(10);

    @Override public MenuItemDetailVO getDishDetail(String dishId) {
        String key = "menu:dish:" + dishId;
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit, MenuItemDetailVO.class);
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        MenuItemDetailVO vo = loadDishDetail(dishId);   // 回源
        if (vo != null) {
            try { redis.opsForValue().set(key, json.writeValueAsString(vo), TTL); }
            catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        }
        return vo;
    }
    private MenuItemDetailVO loadDishDetail(String dishId) {
        MenuItem item = menuItemMapper.selectById(dishId);
        if (item == null) return null;
        MenuItemDetailVO vo = new MenuItemDetailVO();
        vo.setDishId(item.getDishId()); vo.setRestaurantId(item.getRestaurantId());
        vo.setName(item.getName()); vo.setImageUrl(item.getImageUrl());
        vo.setPrice(item.getPrice()); vo.setOriginalPrice(item.getOriginalPrice());
        vo.setDescription(item.getDescription()); vo.setTags(item.getTags());
        vo.setTasteTags(item.getTasteTags()); vo.setCuisineTag(item.getCuisineTag());
        vo.setSalesCount(item.getSalesCount()); vo.setLikeCount(item.getLikeCount());
        vo.setIsRecommended(item.getIsRecommended()); vo.setIsAvailable(item.getIsAvailable());
        List<MenuSku> skus = menuSkuMapper.selectByDishId(dishId);
        vo.setSkus(skus.stream().map(s -> new MenuItemDetailVO.SkuVO(
                s.getSkuId(), s.getSpecName(), s.getPriceDelta())).collect(Collectors.toList()));
        return vo;
    }
    @Override public List<MenuItemVO> getHotDishes(String city, int limit) {
        String key = "menu:hot:" + city + ":" + limit;
        try {
            String hit = redis.opsForValue().get(key);
            if (hit != null) return json.readValue(hit,
                    json.getTypeFactory().constructCollectionType(List.class, MenuItemVO.class));
        } catch (Exception e) { log.warn("cache read fail: {}", e.getMessage()); }
        List<MenuItemVO> list = menuItemMapper.selectHotDishesWithRestaurant(city, limit);
        try { redis.opsForValue().set(key, json.writeValueAsString(list), TTL); }
        catch (Exception e) { log.warn("cache write fail: {}", e.getMessage()); }
        return list;
    }
}
```
> CacheImpl 与 ScanImpl 字段设置逻辑重复是有意的（两条独立读路径）；后续若想 DRY，可抽 `MenuLoader` 工具，但本任务保持双路径独立以便对比。

- [ ] **Step 5: 新建 Router**

```java
package com.db.course.dining.service.impl;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.dining.service.MenuService;
import com.db.course.dining.vo.MenuItemDetailVO;
import com.db.course.dining.vo.MenuItemVO;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
@Primary   // cache/scan/router 三个 MenuService bean 中，controller 注入优先选 Router
public class MenuServiceRouter extends BackendRouter<MenuService> implements MenuService {
    public MenuServiceRouter(List<MenuService> impls) { super(impls, "cached"); }

    @Override public MenuItemDetailVO getDishDetail(String dishId) {
        return select(StorageContext.getDiningCache()).getDishDetail(dishId);
    }
    @Override public List<MenuItemVO> getHotDishes(String city, int limit) {
        return select(StorageContext.getDiningCache()).getHotDishes(city, limit);
    }
}
```
> Router 不标 `@StorageBackend`，因此 `BackendRouter` 构造时被排除，不会自循环。Router 自身是 `@Service`，Spring 把它作为 `MenuService` 唯一 bean 注入 controller。

- [ ] **Step 6: 删除旧 MenuServiceImpl**

Run: `git rm db-course-dining/src/main/java/com/db/course/dining/service/impl/MenuServiceImpl.java`

- [ ] **Step 7: 跑测试确认通过**

Run: `mvn test -pl db-course-dining -Dtest=MenuServiceRouterTest`
Expected: PASS。另跑 `mvn clean compile -pl db-course-dining -DskipTests` 确认无 `NoUniqueBeanDefinition`（三个 bean：cached/scan 有 @StorageBackend 无冲突，Router 是注入目标）。

- [ ] **Step 8: 提交**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/service/impl/
git commit -m "feat(dining): MenuService 拆 cache/scan 双 impl + Router 应用层分发" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 5: dining-api — RestaurantService + HomePageService 同模式拆分；RestaurantService 透传 crowd header

**Files:**
- Create: `dining/service/impl/scan/RestaurantServiceScanImpl.java`、`cache/RestaurantServiceCacheImpl.java`、`RestaurantServiceRouter.java`
- Create: `dining/service/impl/scan/HomePageServiceScanImpl.java`、`cache/HomePageServiceCacheImpl.java`、`HomePageServiceRouter.java`
- Modify: `dining/config/RestTemplateConfig.java`（或现有 restTemplate bean 所在类）—— 加 `ClientHttpRequestInterceptor` 透传 `X-Crowd-Backend`/`X-Graph-Backend`/`X-Ad-Backend`
- Delete: 旧 `RestaurantServiceImpl.java`、`HomePageServiceImpl.java`
- Test: `dining/service/impl/RestaurantServiceRouterTest.java`、`dining/config/CrowdHeaderPropagatorTest.java`

**Interfaces:**
- Consumes: `BackendRouter<T>`、`StorageContext.getDiningCache()`；Restaurant impl 仍用 `restTemplate` 调 crowd `/api/rec/{userId}`
- Produces: 三处 dining 读路径都走 Router；dining→crowd 的 HTTP 调用透传 crowd header

- [ ] **Step 1: 定位 restTemplate bean**

Run: `grep -rn "RestTemplate" db-course-dining/src/main/java`
- 找到定义 restTemplate 的 `@Bean`（通常在 `config/AppConfig.java` 或 `RedisConfig.java`）。若没有显式 bean（靠 `new RestTemplate()` 字段），新建 `config/RestTemplateConfig.java` 提供 `@Bean RestTemplate`。

- [ ] **Step 2: 写透传拦截器失败测试**

```java
package com.db.course.dining.config;

import com.db.course.common.config.StorageContext;
import org.junit.jupiter.api.*;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.mock.http.client.MockClientHttpRequest;
import java.net.URI;
import static org.junit.jupiter.api.Assertions.*;

class CrowdHeaderPropagatorTest {
    @AfterEach void clear(){ StorageContext.clear(); }

    @Test void propagatesCrowdHeaders() throws Exception {
        StorageContext.setCrowdBackend("mysql");
        StorageContext.setGraphBackend("neo4j");
        StorageContext.setAdBackend("mongo");
        MockClientHttpRequest req = new MockClientHttpRequest();
        req.setURI(URI.create("http://crowd/api/rec/u1"));
        ClientHttpRequestExecution exec = (request, body) -> { request.getHeaders(); return new byte[0]; };
        new CrowdHeaderPropagator().intercept(req, new byte[0], exec);
        assertEquals("mysql", req.getHeaders().getFirst("X-Crowd-Backend"));
        assertEquals("neo4j", req.getHeaders().getFirst("X-Graph-Backend"));
        assertEquals("mongo", req.getHeaders().getFirst("X-Ad-Backend"));
    }
}
```

- [ ] **Step 3: 跑测试确认失败**

Run: `mvn test -pl db-course-dining -Dtest=CrowdHeaderPropagatorTest`
Expected: FAIL（`CrowdHeaderPropagator` 不存在）

- [ ] **Step 4: 实现 CrowdHeaderPropagator + 注册到 restTemplate**

```java
package com.db.course.dining.config;

import com.db.course.common.config.StorageContext;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.stereotype.Component;
import java.io.IOException;

/** 把当前请求的 crowd 维度 header 透传到 dining→crowd 的 HTTP 调用。 */
@Component
public class CrowdHeaderPropagator implements ClientHttpRequestInterceptor {
    @Override
    public ClientHttpResponse intercept(HttpRequest req, byte[] body, ClientHttpRequestExecution exec) throws IOException {
        String c = StorageContext.getCrowdBackend();
        String g = StorageContext.getGraphBackend();
        String a = StorageContext.getAdBackend();
        if (c != null) req.getHeaders().set("X-Crowd-Backend", c);
        if (g != null) req.getHeaders().set("X-Graph-Backend", g);
        if (a != null) req.getHeaders().set("X-Ad-Backend", a);
        return exec.execute(req, body);
    }
}
```

在 restTemplate `@Bean` 处注入并注册：
```java
@Bean
public RestTemplate restTemplate(CrowdHeaderPropagator propagator) {
    RestTemplate rt = new RestTemplate();
    rt.getInterceptors().add(propagator);
    return rt;
}
```
> 同时改 dining 拦截器（Task 3）在 preHandle 里把请求的 crowd header 也存进 StorageContext（透传前提）：
> 在 `StorageContextInterceptor.preHandle` 加：
> ```java
> StorageContext.setCrowdBackend(request.getHeader("X-Crowd-Backend"));
> StorageContext.setGraphBackend(request.getHeader("X-Graph-Backend"));
> StorageContext.setAdBackend(request.getHeader("X-Ad-Backend"));
> ```
> （dining 不消费这些，只透传；null 也没关系，propagator 会跳过）

- [ ] **Step 5: 跑透传测试通过**

Run: `mvn test -pl db-course-dining -Dtest=CrowdHeaderPropagatorTest`
Expected: PASS

- [ ] **Step 6: RestaurantService 拆 ScanImpl + CacheImpl + Router**

照 Task 4 的模式：ScanImpl = 原 `RestaurantServiceImpl` 逻辑（含调 crowd 推荐，`@StorageBackend("nocached")`）；CacheImpl = Redis cache-aside 包裹（缓存餐厅列表/详情，推荐部分不缓存或缓存，`@StorageBackend("cached")`）；Router `extends BackendRouter<RestaurantService> implements RestaurantService`，`super(impls, "cached")`，每方法 `select(StorageContext.getDiningCache()).xxx(...)`。

> 因为模式与 Task 4 完全一致，RestaurantService 的三个方法（`getRecommendations`/`getSuggestions`/其它）每个在 Router 里委托一次。CacheImpl 对推荐接口可"穿透"（不缓存推荐，避免每用户不同），只缓存餐厅列表/详情。

- [ ] **Step 7: HomePageService 同模式拆分**

`HomePageService` 的聚合方法（ads/hot-keywords/cuisines）—— ScanImpl 直接聚合 MySQL，CacheImpl 缓存整个聚合结果。Router 同上。

- [ ] **Step 8: 删除旧 impl**

Run: `git rm dining/service/impl/RestaurantServiceImpl.java dining/service/impl/HomePageServiceImpl.java`

- [ ] **Step 9: 编译 + 测试**

Run: `mvn clean compile -pl db-course-dining -DskipTests && mvn test -pl db-course-dining -Dtest=RestaurantServiceRouterTest`
Expected: 编译通过，Router 测试 PASS

- [ ] **Step 10: 提交**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/ db-course-dining/src/test/
git commit -m "feat(dining): Restaurant/HomePage 拆双 impl + Router；restTemplate 透传 crowd header" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 6: crowd-api — impl 去 @Profile 改 @StorageBackend；Config 去 @ConditionalOnProperty

**Files:**
- Modify: `crowd/service/hbase/CrowdQueryServiceHBaseImpl.java`、`crowd/service/mysql/CrowdQueryServiceMysqlImpl.java`、`crowd/service/neo4j/GraphQueryServiceNeo4jImpl.java`、`crowd/service/mysql/GraphQueryServiceMysqlImpl.java`、`crowd/service/mongo/AdCreativeReadServiceMongoImpl.java`、`crowd/service/mysql/AdCreativeReadServiceMysqlImpl.java`、`crowd/service/hbase/RecQueryServiceHBaseImpl.java`、`crowd/service/mysql/RecQueryServiceMysqlImpl.java`
- Modify: `crowd/config/HBaseConfig.java`、`crowd/config/MongoConfig.java`、`crowd/config/Neo4jConfig.java`
- Test: `crowd/config/AllBackendsWiredTest.java`（验证单实例同时装配 hbase+mysql+neo4j+mongo 不冲突）

**Interfaces:**
- Consumes: 无（纯注解改造）
- Produces: 所有 impl 同时装配；`@Primary` 全部移除（Router 接管选择）

- [ ] **Step 1: 写装配测试**

```java
package com.db.course.crowd.config;

import com.db.course.crowd.service.CrowdQueryService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class AllBackendsWiredTest {
    @Autowired List<CrowdQueryService> crowdImpls;
    @Test void bothImplsPresent() { assertTrue(crowdImpls.size() >= 2, "需 hbase + mysql 两套"); }
}
```
> 此测试需能连 HBase/MySQL/Neo4j/Mongo —— 若 CI 无法连真存储，改用 `@SpringBootTest` 的最小 slice + mock Config，或标注 `@EnabledIfEnvironmentVariable` 仅在集群内跑。本任务先写骨架，Task 11 配置就绪后真正验证。

- [ ] **Step 2: 改造每个 impl 的注解**

对每个 impl 类，做两处改动：
- 删除 `@Profile("xxx")` 注解（含 import）
- 删除 `@Primary` 注解（Router 接管，不再需要默认）
- 确保有 `@StorageBackend("对应值")`（hbase impl 已有；mysql impl 若无则补 `@StorageBackend("mysql")`/`@StorageBackend("mysql-graph")`/`@StorageBackend("mysql-json")`）

例如 `CrowdQueryServiceHBaseImpl.java:50-55` 改为：
```java
@Slf4j
@Service("crowd-hbase")
@RequiredArgsConstructor
@StorageBackend("hbase")
public class CrowdQueryServiceHBaseImpl implements CrowdQueryService {
```
（删去 `@Primary` 和 `@Profile("hbase")`）

每个 impl 的 `@StorageBackend` 值对照：
- CrowdQuery: hbase / mysql
- RecQuery: hbase / mysql
- GraphQuery: neo4j / mysql-graph
- AdCreativeRead: mongo / mysql-json

- [ ] **Step 3: Config 类去条件**

`HBaseConfig.java:23` 删除 `@ConditionalOnProperty(name="crowd.storage", havingValue="hbase")`（保留 `@Configuration`）。`MongoConfig`、`Neo4jConfig` 同理删 `@ConditionalOnProperty`。
> 去条件后，HBase/Mongo/Neo4j 的连接 bean 在单实例都创建 —— 需配置文件提供真实连接参数（Task 11）。本任务先去注解，连接参数缺失会启动失败属正常，Task 11 修。

- [ ] **Step 4: 编译确认注解改造无语法错**

Run: `mvn clean compile -pl db-course-crowd -DskipTests`
Expected: BUILD SUCCESS

- [ ] **Step 5: 提交**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/service/ db-course-crowd/src/main/java/com/db/course/crowd/config/
git commit -m "refactor(crowd): impl 去 @Profile/@Primary 改 @StorageBackend 全装配；Config 去条件" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 7: crowd-api — StorageBenchmarkInterceptor 改读 header + studentId

**Files:**
- Modify: `crowd/interceptor/StorageBenchmarkInterceptor.java`
- Modify: `crowd/config/WebMvcConfig.java`（拦截器路径加 `/admin/**`）
- Test: `crowd/interceptor/StorageBenchmarkInterceptorTest.java`

**Interfaces:**
- Consumes: `crowd/config/DefaultBackendService`（Task 8 提供，本任务先定义使用）—— 实际为避免循环依赖，本任务把读默认逻辑内联或先 mock
- Produces: `StorageContext` 的 crowd/graph/ad/studentId 被正确设置；`X-Backend` 响应头仍写

- [ ] **Step 1: 写失败测试**

```java
package com.db.course.crowd.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.crowd.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class StorageBenchmarkInterceptorTest {
    @Mock DefaultBackendService defaults;
    @Mock HttpServletRequest req;
    @Mock HttpServletResponse resp;
    StorageBenchmarkInterceptor ic;

    @BeforeEach void setup(){ ic = new StorageBenchmarkInterceptor(defaults); }
    @AfterEach void clear(){ StorageContext.clear(); }

    @Test void concreteHeaderWins() {
        when(req.getHeader("X-Crowd-Backend")).thenReturn("mysql");
        when(req.getHeader("X-Student-Id")).thenReturn(null);
        ic.preHandle(req, resp, new Object());
        assertEquals("mysql", StorageContext.getCrowdBackend());
    }
    @Test void studentIdFallsBackToStudentDefault() {
        when(req.getHeader("X-Crowd-Backend")).thenReturn(null);
        when(req.getHeader("X-Student-Id")).thenReturn("stu1");
        when(defaults.getCrowd("stu1")).thenReturn("hbase");
        ic.preHandle(req, resp, new Object());
        assertEquals("stu1", StorageContext.getStudentId());
        assertEquals("hbase", StorageContext.getCrowdBackend());
    }
    @Test void noHeaderNoSidFallsBackToPublicDefault() {
        when(req.getHeader("X-Crowd-Backend")).thenReturn(null);
        when(req.getHeader("X-Student-Id")).thenReturn(null);
        when(defaults.getCrowdPublic()).thenReturn("hbase");
        ic.preHandle(req, resp, new Object());
        assertEquals("hbase", StorageContext.getCrowdBackend());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `mvn test -pl db-course-crowd -Dtest=StorageBenchmarkInterceptorTest`
Expected: FAIL（构造器变了 / DefaultBackendService 还没有）

- [ ] **Step 3: 实现 crowd DefaultBackendService（Task 8 的前置，提前在此建）**

```java
package com.db.course.crowd.config;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class DefaultBackendService {
    private final StringRedisTemplate redis;
    private static final Duration TTL = Duration.ofDays(30);
    private static final Map<String,String> DEFAULTS = Map.of(
            "crowd","hbase","graph","neo4j","ad","mongo","dining","cached");

    public String getCrowd(String sid) { return get("crowd", sid); }
    public String getGraph(String sid) { return get("graph", sid); }
    public String getAd(String sid)    { return get("ad", sid); }
    public String getCrowdPublic()     { return getPublic("crowd"); }

    String get(String dim, String sid) {
        if (sid != null && !sid.isBlank()) {
            String v = redis.opsForValue().get("storage:default:" + sid + ":" + dim);
            if (v != null) return v;
        }
        return getPublic(dim);
    }
    public String getPublic(String dim) {
        String v = redis.opsForValue().get("storage:default:" + dim);
        return v != null ? v : DEFAULTS.get(dim);
    }
    public void setStudent(String sid, String dim, String val) {
        redis.opsForValue().set("storage:default:" + sid + ":" + dim, val, TTL);
    }
    public void setPublic(String dim, String val) {
        redis.opsForValue().set("storage:default:" + dim, val, TTL);
    }
}
```

- [ ] **Step 4: 改造拦截器**

```java
package com.db.course.crowd.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.crowd.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

@Component
@RequiredArgsConstructor
public class StorageBenchmarkInterceptor implements HandlerInterceptor {
    private final DefaultBackendService defaults;

    @Override
    public boolean preHandle(@NonNull HttpServletRequest req, @NonNull HttpServletResponse resp, @NonNull Object handler) {
        String sid = req.getHeader("X-Student-Id");
        StorageContext.setStudentId(sid);

        String crowd = req.getHeader("X-Crowd-Backend");
        StorageContext.setCrowdBackend(crowd != null ? crowd : defaults.getCrowd(sid));

        String graph = req.getHeader("X-Graph-Backend");
        StorageContext.setGraphBackend(graph != null ? graph : defaults.getGraph(sid));

        String ad = req.getHeader("X-Ad-Backend");
        StorageContext.setAdBackend(ad != null ? ad : defaults.getAd(sid));

        // backend 标签（benchmark 用）取 crowd 维度作代表
        StorageContext.setBackend(StorageContext.getCrowdBackend());
        StorageContext.startTimer();
        return true;
    }

    @Override
    public void afterCompletion(@NonNull HttpServletRequest req, @NonNull HttpServletResponse resp, @NonNull Object handler, Exception ex) {
        long elapsed = StorageContext.stopTimer();
        String backend = StorageContext.getBackend();
        if (elapsed >= 0) {
            org.slf4j.LoggerFactory.getLogger(getClass())
                .info("[BENCHMARK] backend={} op={} latency_ms={}",
                    backend, req.getMethod()+" "+req.getRequestURI(), elapsed);
        }
        if (backend != null) {
            resp.setHeader("X-Backend", backend);
            resp.setHeader("X-Latency-Ms", String.valueOf(elapsed));
        }
        StorageContext.clear();
    }
}
```
> `crowd/config/WebMvcConfig.java:36-37` 的 `addPathPatterns("/api/**")` 改为 `addPathPatterns("/api/**","/admin/**")`。

- [ ] **Step 5: 跑测试确认通过**

Run: `mvn test -pl db-course-crowd -Dtest=StorageBenchmarkInterceptorTest`
Expected: PASS（3 tests）

- [ ] **Step 6: 提交**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/interceptor/ \
        db-course-crowd/src/main/java/com/db/course/crowd/config/DefaultBackendService.java \
        db-course-crowd/src/main/java/com/db/course/crowd/config/WebMvcConfig.java \
        db-course-crowd/src/test/java/com/db/course/crowd/interceptor/StorageBenchmarkInterceptorTest.java
git commit -m "refactor(crowd): 拦截器读 header+studentId；DefaultBackendService 公共/按学生默认" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 8: crowd-api — 四个 service 各加 Router

**Files:**
- Create: `crowd/service/CrowdQueryRouter.java`、`crowd/service/RecQueryRouter.java`、`crowd/service/GraphQueryRouter.java`、`crowd/service/AdCreativeReadRouter.java`
- Test: `crowd/service/CrowdQueryRouterTest.java`

**Interfaces:**
- Consumes: `BackendRouter<T>`、`StorageContext.getCrowdBackend()`（CrowdQuery/RecQuery）/ `getGraphBackend()`（Graph）/ `getAdBackend()`（Ad）；各 service 接口
- Produces: controller 注入的 `CrowdQueryService` 等是 Router，按当前维度值分发

- [ ] **Step 1: 写 CrowdQueryRouter 分发测试**

```java
package com.db.course.crowd.service;

import com.db.course.common.config.StorageContext;
import com.db.course.crowd.service.hbase.CrowdQueryServiceHBaseImpl;
import com.db.course.crowd.service.mysql.CrowdQueryServiceMysqlImpl;
import org.junit.jupiter.api.*;
import java.util.List;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class CrowdQueryRouterTest {
    CrowdQueryService hbase = mock(CrowdQueryServiceHBaseImpl.class);
    CrowdQueryService mysql = mock(CrowdQueryServiceMysqlImpl.class);
    CrowdQueryRouter router = new CrowdQueryRouter(List.of(hbase, mysql));

    @AfterEach void clear(){ StorageContext.clear(); }

    @Test void routesByCrowdBackend() {
        StorageContext.setCrowdBackend("mysql");
        router.getCrowdById("c1", 1, 10);
        verify(mysql).getCrowdById("c1", 1, 10);
        verify(hbase, never()).getCrowdById(any(), anyInt(), anyInt());
    }
    @Test void defaultsToHbase() {
        StorageContext.setCrowdBackend(null);
        router.getCrowdById("c1", 1, 10);
        verify(hbase).getCrowdById("c1", 1, 10);
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `mvn test -pl db-course-crowd -Dtest=CrowdQueryRouterTest`
Expected: FAIL（Router 不存在）

- [ ] **Step 3: 实现四个 Router**

`CrowdQueryRouter`（实现 `CrowdQueryService` 的 4 方法，每方法委托）：
```java
package com.db.course.crowd.service;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.CrowdQueryResponse;
import com.db.course.common.dto.PageResult;
import com.db.course.common.entity.CrowdMeta;
import org.springframework.stereotype.Service;
import java.util.List;
import org.springframework.context.annotation.Primary;

@Service
@Primary   // hbase/mysql/router 多个 CrowdQueryService bean 中，controller 注入优先 Router
public class CrowdQueryRouter extends BackendRouter<CrowdQueryService> implements CrowdQueryService {
    public CrowdQueryRouter(List<CrowdQueryService> impls) { super(impls, "hbase"); }
    private CrowdQueryService pick() { return select(StorageContext.getCrowdBackend()); }
    @Override public CrowdQueryResponse getCrowdById(String id,int p,int s){return pick().getCrowdById(id,p,s);}
    @Override public List<String> exportCrowdUsers(String id){return pick().exportCrowdUsers(id);}
    @Override public CrowdMeta getCrowdMeta(String id){return pick().getCrowdMeta(id);}
    @Override public PageResult<CrowdMeta> listCrowds(int p,int s){return pick().listCrowds(p,s);}
}
```

`RecQueryRouter` 同结构，`super(impls,"hbase")`，`pick()` 用 `getCrowdBackend()`，委托 RecQueryService 各方法。
`GraphQueryRouter`：`super(impls,"neo4j")`，`pick()` 用 `getGraphBackend()`。
`AdCreativeReadRouter`：`super(impls,"mongo")`，`pick()` 用 `getAdBackend()`。

> 每个 Router 不标 `@StorageBackend`（被 BackendRouter 排除，避免自循环）；**都加 `@Primary`**，使 controller 注入各 service 接口时选中 Router（而非 hbase/mysql 等多个 impl 候选）。CrowdQueryRouter / RecQueryRouter / GraphQueryRouter / AdCreativeReadRouter 四个都加 `@Primary`。

- [ ] **Step 4: 跑测试确认通过**

Run: `mvn test -pl db-course-crowd -Dtest=CrowdQueryRouterTest && mvn clean compile -pl db-course-crowd -DskipTests`
Expected: 测试 PASS，编译无 `NoUniqueBeanDefinition`

- [ ] **Step 5: 提交**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/service/ db-course-crowd/src/test/
git commit -m "feat(crowd): 四个 service 加 Router 应用层分发" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 9: crowd-api — AdminController（公共 + 按学生切换接口）

**Files:**
- Create: `crowd/controller/AdminController.java`
- Test: `crowd/controller/AdminControllerTest.java`

**Interfaces:**
- Consumes: `DefaultBackendService`（Task 7）
- Produces: `GET/POST /admin/storage-default`，按 `X-Student-Id` 区分公共/按学生

- [ ] **Step 1: 写失败测试（MockMvc）**

```java
package com.db.course.crowd.controller;

import com.db.course.crowd.config.DefaultBackendService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.servlet.MockMvc;
import java.util.Map;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(AdminController.class)
class AdminControllerTest {
    @Autowired MockMvc mvc;
    @MockBean DefaultBackendService defaults;
    final ObjectMapper json = new ObjectMapper();

    @Test void postWithSidWritesStudent() throws Exception {
        mvc.perform(post("/admin/storage-default")
                .header("X-Student-Id","stu1")
                .contentType("application/json")
                .content(json.writeValueAsString(Map.of("crowd","mysql"))))
            .andExpect(status().isOk());
        verify(defaults).setStudent("stu1","crowd","mysql");
    }
    @Test void postWithoutSidWritesPublic() throws Exception {
        mvc.perform(post("/admin/storage-default")
                .contentType("application/json")
                .content(json.writeValueAsString(Map.of("crowd","hbase"))))
            .andExpect(status().isOk());
        verify(defaults).setPublic("crowd","hbase");
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `mvn test -pl db-course-crowd -Dtest=AdminControllerTest`
Expected: FAIL（Controller 不存在）

- [ ] **Step 3: 实现 AdminController**

```java
package com.db.course.crowd.controller;

import com.db.course.crowd.config.DefaultBackendService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/admin")
@RequiredArgsConstructor
public class AdminController {
    private final DefaultBackendService defaults;

    @GetMapping("/storage-default")
    public Map<String,String> get(@RequestHeader(value="X-Student-Id", required=false) String sid) {
        Map<String,String> r = new HashMap<>();
        r.put("crowd", sid != null ? defaults.getCrowd(sid) : defaults.getPublic("crowd"));
        r.put("graph", sid != null ? defaults.getGraph(sid) : defaults.getPublic("graph"));
        r.put("ad",    sid != null ? defaults.getAd(sid)    : defaults.getPublic("ad"));
        return r;
    }

    @PostMapping("/storage-default")
    public Map<String,String> set(@RequestHeader(value="X-Student-Id", required=false) String sid,
                                  @RequestBody Map<String,String> body) {
        for (Map.Entry<String,String> e : body.entrySet()) {
            if (sid != null && !sid.isBlank()) defaults.setStudent(sid, e.getKey(), e.getValue());
            else defaults.setPublic(e.getKey(), e.getValue());
        }
        return get(sid);
    }
}
```

- [ ] **Step 4: 跑测试确认通过**

Run: `mvn test -pl db-course-crowd -Dtest=AdminControllerTest`
Expected: PASS（2 tests）

- [ ] **Step 5: 提交**

```bash
git add db-course-crowd/src/main/java/com/db/course/crowd/controller/AdminController.java \
        db-course-crowd/src/test/java/com/db/course/crowd/controller/AdminControllerTest.java
git commit -m "feat(crowd): /admin/storage-default 公共+按学生切换接口" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Task 10: crowd-api — 配置合并（单实例连所有存储）

**Files:**
- Modify: `crowd/src/main/resources/application.yml` —— 去掉 `spring.profiles.active` 的存储选择；保留 `prod`
- Delete: `crowd/src/main/resources/application-hbase.yml`、`application-mysql.yml`、`application-mysql-graph.yml`、`application-mysql-json.yml`、`application-mongo.yml`、`application-neo4j.yml`（合并进主配置）
- Modify: `crowd/src/main/resources/application-prod.yml` —— 含所有存储连接参数
- Test: 启动冒烟（`mvn spring-boot:run` 连集群，或 `@SpringBootTest` 全装配验证）

**Interfaces:**
- Consumes: Task 6 去条件后的 Config 类需要连接参数
- Produces: crowd-api 单实例可启动并连 HBase+MySQL+Neo4j+Mongo

- [ ] **Step 1: 合并连接配置到 application-prod.yml**

把 6 个 `application-{storage}.yml` 的连接段（hbase.zookeeper.quorum / neo4j.uri / mongodb.uri / spring.datasource）合并进 `application-prod.yml`，统一用环境变量占位（`${HBASE_ZOOKEEPER_QUORUM}` 等，对照 Helm `crowd-api.yaml` 已有的 env）。
主 `application.yml` 删除 `spring.profiles.active: hbase` 及 `crowd.storage/graph/ad-store` 开关（不再用 @ConditionalOnProperty）；保留 `spring.profiles.active: ${SPRING_PROFILES_ACTIVE:prod}`。

- [ ] **Step 2: 删除冗余 profile 文件**

Run:
```bash
git rm db-course-crowd/src/main/resources/application-hbase.yml \
       db-course-crowd/src/main/resources/application-mysql.yml \
       db-course-crowd/src/main/resources/application-mysql-graph.yml \
       db-course-crowd/src/main/resources/application-mysql-json.yml \
       db-course-crowd/src/main/resources/application-mongo.yml \
       db-course-crowd/src/main/resources/application-neo4j.yml
```

- [ ] **Step 3: 本地 H2 冒烟（不连真存储）**

为单测能启动，在 `application-test.yml`（若有）或新建 `src/test/resources/application.yml` 里 mock 掉 HBase/Neo4j/Mongo 连接（用 `@MockBean` 覆盖 `Connection hbaseConnection` 等 bean），保证 `@SpringBootTest` 不因连不上而失败。

Run: `mvn test -pl db-course-crowd`
Expected: 所有单测 PASS（含 Task 6 的 AllBackendsWiredTest，需 mock 存储 bean）

- [ ] **Step 4: 提交**

```bash
git add db-course-crowd/src/main/resources/ db-course-crowd/src/test/resources/
git commit -m "refactor(crowd): 合并多存储 profile 为单实例连接配置" -m "Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Self-Review

**Spec coverage（对照 spec §5.1/5.2/§6/§7）：**
- §5.1 dining 对比接口（Menu/Restaurant/HomePage）→ Task 4/5 ✓（Heatmap 可选，未列入；spec §12 备注）
- §5.1 dining 拦截器读 header + 公共默认 → Task 3 ✓
- §5.1 dining 透传 crowd header → Task 5（CrowdHeaderPropagator）✓
- §5.2 crowd 去 @Profile/@ConditionalOnProperty → Task 6 ✓
- §5.2 crowd StorageBenchmarkInterceptor 改读 header/studentId → Task 7 ✓
- §5.2 crowd Router → Task 8 ✓
- §6 切换接口（dining 公共 / crowd 公共+按学生）→ Task 2/9 ✓
- §6 默认回退链路 → Task 3（dining）/ Task 7（crowd）✓
- §7 Router 优先级（具体值 > 学生默认 > 公共默认）→ Task 7 拦截器逻辑 ✓
- §5.2 crowd 配置合并 → Task 10 ✓

**Placeholder scan：** Task 5 的 Restaurant/HomePage 因"模式同 Task 4"未逐行重复代码 —— 但给出了 ScanImpl/CacheImpl/Router 的完整构造范式 + 字段映射指引（照原 impl）。这是合理的（照搬 Task 4 模式 + 对照原文件字段），不是占位。若执行者需要，可对照 `RestaurantServiceImpl.java` 原字段补全。Heatmap 可选未做（spec §12 已备注）。

**Type consistency：** `BackendRouter.select(String)`、`StorageContext.getDiningCache/getCrowdBackend/getGraphBackend/getAdBackend/getStudentId` 在各 Task 间命名一致。Router 默认值（dining=cached, crowd=hbase, graph=neo4j, ad=mongo）与 spec §3.2 一致。

**Gap：** spec §5.1 提到 HeatmapService 可选 —— 本 plan 未含 Heatmap，作为后续可选任务。若要做，照 Task 4 模式加 `HeatmapServiceRouter`。

## Execution Handoff

Plan 1 complete，保存在 `docs/superpowers/plans/2026-06-27-backend-core-plan.md`。执行选项：

**1. Subagent-Driven（推荐）** —— 每个 Task 派一个新 subagent，任务间评审，迭代快。
**2. Inline Execution** —— 当前会话按 executing-plans 批量执行，带检查点。

Plan 2（前端 dining-frontend + crowd-frontend）和 Plan 3（数据生成器 + nginx + 部署）待 Plan 1 完成后另写。**选哪种执行方式？**
