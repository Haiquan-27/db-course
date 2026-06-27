package com.db.course.crowd.config;

import com.db.course.crowd.interceptor.StorageBenchmarkInterceptor;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Web MVC configuration.
 * <p>
 * Configures CORS for cross-origin requests from the frontend (Vue dev server on port 5174)
 * and registers the {@link StorageBenchmarkInterceptor} to record storage backend latency
 * for all API requests.
 */
@Configuration
@RequiredArgsConstructor
public class WebMvcConfig implements WebMvcConfigurer {

    private final StorageBenchmarkInterceptor benchmarkInterceptor;

    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/**")
                .allowedOriginPatterns("*")
                .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
                .allowedHeaders("*")
                .allowCredentials(true)
                .maxAge(3600);
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(benchmarkInterceptor)
                .addPathPatterns("/api/**", "/admin/**")
                .excludePathPatterns("/api/health");
    }
}
