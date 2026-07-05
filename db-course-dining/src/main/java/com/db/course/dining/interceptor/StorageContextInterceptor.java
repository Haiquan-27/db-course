package com.db.course.dining.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.dining.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Interceptor that sets the dining-cache context and starts a latency timer
 * for each incoming request.
 *
 * Reads the {@code X-Dining-Cache} header; if absent/blank, falls back to the
 * Redis-backed public default ({@link DefaultBackendService#getPublic(String)}).
 */
@Component
@RequiredArgsConstructor
public class StorageContextInterceptor implements HandlerInterceptor {
    private final DefaultBackendService defaults;

    @Override
    public boolean preHandle(HttpServletRequest request,
                             HttpServletResponse response,
                             Object handler) {
        String cache = request.getHeader("X-Dining-Cache");
        if (cache == null || cache.isBlank()) {
            cache = defaults.getPublic("dining");
        }
        StorageContext.setDiningCache(cache);
        // 透传 crowd 维度 header —— dining 不消费，只供 CrowdHeaderPropagator 转发到 crowd-api
        StorageContext.setCrowdBackend(request.getHeader("X-Crowd-Backend"));
        StorageContext.setGraphBackend(request.getHeader("X-Graph-Backend"));
        StorageContext.setAdBackend(request.getHeader("X-Ad-Backend"));
        StorageContext.setStudentId(request.getHeader("X-Student-Id"));
        StorageContext.startTimer();
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request,
                                HttpServletResponse response,
                                Object handler,
                                Exception ex) {
        StorageContext.clear();
    }
}
