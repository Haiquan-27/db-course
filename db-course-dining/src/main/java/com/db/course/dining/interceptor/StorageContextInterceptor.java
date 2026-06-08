package com.db.course.dining.interceptor;

import com.db.course.common.config.StorageContext;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Interceptor that sets the storage backend context and starts a latency timer
 * for each incoming request.
 *
 * This interceptor is part of the @Profile switching mechanism: it records
 * which storage backend served the request so the response can include it
 * for benchmarking visibility.
 */
@Component
public class StorageContextInterceptor implements HandlerInterceptor {

    @Override
    public boolean preHandle(HttpServletRequest request,
                             HttpServletResponse response,
                             Object handler) {
        // Default backend for System A is mysql
        StorageContext.setBackend("mysql");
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
