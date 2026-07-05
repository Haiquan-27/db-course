package com.db.course.crowd.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.crowd.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.slf4j.LoggerFactory;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Interceptor that resolves per-request storage backends (crowd/graph/ad) for
 * each dimension and records latency for benchmarking.
 * <p>
 * Resolution order per dimension:
 * <ol>
 *   <li>explicit request header (e.g. {@code X-Crowd-Backend})</li>
 *   <li>per-student default from {@link DefaultBackendService} (if {@code X-Student-Id} present)</li>
 *   <li>public default</li>
 *   <li>built-in fallback (crowd=hbase, graph=neo4j, ad=mongo)</li>
 * </ol>
 * In {@code afterCompletion} logs {@code [BENCHMARK] backend={} op={} latency_ms={} student={}}
 * and writes {@code X-Backend} / {@code X-Latency-Ms} response headers.
 * <p>
 * Registered in {@link com.db.course.crowd.config.WebMvcConfig}.
 */
@Component
@RequiredArgsConstructor
public class StorageBenchmarkInterceptor implements HandlerInterceptor {

    private final DefaultBackendService defaults;

    @Override
    public boolean preHandle(@NonNull HttpServletRequest req,
                             @NonNull HttpServletResponse resp,
                             @NonNull Object handler) {
        String sid = req.getHeader("X-Student-Id");
        StorageContext.setStudentId(sid);
        boolean hasSid = sid != null && !sid.isBlank();

        String crowd = req.getHeader("X-Crowd-Backend");
        StorageContext.setCrowdBackend(crowd != null ? crowd
                : (hasSid ? defaults.getCrowd(sid) : defaults.getCrowdPublic()));

        String graph = req.getHeader("X-Graph-Backend");
        StorageContext.setGraphBackend(graph != null ? graph
                : (hasSid ? defaults.getGraph(sid) : defaults.getPublic("graph")));

        String ad = req.getHeader("X-Ad-Backend");
        StorageContext.setAdBackend(ad != null ? ad
                : (hasSid ? defaults.getAd(sid) : defaults.getPublic("ad")));

        // 定向投放策略:polyglot(HBase+Neo4j+Mongo) / mysql(全 MySQL)。默认 polyglot。
        String targeting = req.getHeader("X-Targeting-Backend");
        StorageContext.setTargetingBackend(targeting != null && !targeting.isBlank() ? targeting : "polyglot");

        // backend tag (for benchmark) uses crowd dimension as the representative
        StorageContext.setBackend(StorageContext.getCrowdBackend());
        StorageContext.startTimer();
        return true;
    }

    @Override
    public void afterCompletion(@NonNull HttpServletRequest req,
                                @NonNull HttpServletResponse resp,
                                @NonNull Object handler,
                                Exception ex) {
        long elapsed = StorageContext.stopTimer();
        String backend = StorageContext.getBackend();
        String sid = StorageContext.getStudentId();
        if (elapsed >= 0) {
            LoggerFactory.getLogger(getClass())
                    .info("[BENCHMARK] backend={} op={} latency_ms={} student={}",
                            backend, req.getMethod() + " " + req.getRequestURI(), elapsed,
                            sid != null ? sid : "-");
        }
        if (backend != null) {
            resp.setHeader("X-Backend", backend);
            resp.setHeader("X-Latency-Ms", String.valueOf(elapsed));
        }
        StorageContext.clear();
    }
}
