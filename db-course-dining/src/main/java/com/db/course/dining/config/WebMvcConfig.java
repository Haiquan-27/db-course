package com.db.course.dining.config;

import com.db.course.dining.interceptor.StorageContextInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Web MVC configuration: CORS and interceptors.
 */
@Configuration
public class WebMvcConfig implements WebMvcConfigurer {

    private final StorageContextInterceptor storageContextInterceptor;

    public WebMvcConfig(StorageContextInterceptor storageContextInterceptor) {
        this.storageContextInterceptor = storageContextInterceptor;
    }

    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/api/v1/track/**")
                .allowedOrigins(
                        "http://localhost:5174",
                        "http://localhost:5173",
                        "http://ad.cdp.bbt.sspu.edu.cn",
                        "https://ad.cdp.bbt.sspu.edu.cn",
                        "http://dine.cdp.bbt.sspu.edu.cn",
                        "https://dine.cdp.bbt.sspu.edu.cn",
                        "http://dashboard.cdp.bbt.sspu.edu.cn",
                        "https://dashboard.cdp.bbt.sspu.edu.cn"
                )
                .allowedMethods("GET", "POST", "OPTIONS")
                .allowedHeaders("*")
                .allowCredentials(true)
                .maxAge(3600);

        registry.addMapping("/**")
                .allowedOriginPatterns("*")
                .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
                .allowedHeaders("*")
                .allowCredentials(true)
                .maxAge(3600);
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(storageContextInterceptor)
                .addPathPatterns("/api/**");
    }
}
