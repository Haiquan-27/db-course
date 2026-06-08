package com.db.course.crowd.interceptor;

import com.db.course.common.config.StorageContext;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.env.Environment;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.ModelAndView;

import java.util.Arrays;
import java.util.stream.Collectors;

/**
 * Interceptor that records storage backend and operation latency for every request.
 * <p>
 * In preHandle: sets the active profile as the storage backend in StorageContext
 * and starts the timer.
 * In afterCompletion: logs the elapsed time with SLF4J in the format:
 * {@code [BENCHMARK] backend={} operation={} latency_ms={}}
 * <p>
 * Registered in {@link com.db.course.crowd.config.WebMvcConfig}.
 */
@Slf4j
@Component
public class StorageBenchmarkInterceptor implements HandlerInterceptor {

    private final Environment environment;

    public StorageBenchmarkInterceptor(Environment environment) {
        this.environment = environment;
    }

    @Override
    public boolean preHandle(@NonNull HttpServletRequest request,
                             @NonNull HttpServletResponse response,
                             @NonNull Object handler) {
        // Determine the active backend from active profiles
        String[] activeProfiles = environment.getActiveProfiles();
        String backend = Arrays.stream(activeProfiles)
                .filter(p -> p.equals("hbase") || p.equals("mysql") || p.equals("neo4j")
                        || p.equals("mysql-graph") || p.equals("mongo") || p.equals("mysql-json"))
                .findFirst()
                .orElse("unknown");

        StorageContext.setBackend(backend);
        StorageContext.startTimer();
        return true;
    }

    @Override
    public void afterCompletion(@NonNull HttpServletRequest request,
                                @NonNull HttpServletResponse response,
                                @NonNull Object handler,
                                Exception ex) {
        long elapsed = StorageContext.stopTimer();
        String backend = StorageContext.getBackend();
        String operation = request.getMethod() + " " + request.getRequestURI();

        if (elapsed >= 0) {
            log.info("[BENCHMARK] backend={} operation={} latency_ms={}",
                    backend != null ? backend : "unknown", operation, elapsed);
        }

        // Add backend info to response header for debugging
        if (backend != null) {
            response.setHeader("X-Backend", backend);
            response.setHeader("X-Latency-Ms", String.valueOf(elapsed));
        }

        // Clean up ThreadLocal to prevent memory leaks
        StorageContext.clear();
    }
}
