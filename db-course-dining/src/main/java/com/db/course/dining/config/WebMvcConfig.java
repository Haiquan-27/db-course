package com.db.course.dining.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Web MVC configuration: CORS for cross-origin requests from the frontend.
 */
@Configuration
public class WebMvcConfig implements WebMvcConfigurer {

    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/api/**")
                .allowedOriginPatterns(
                        "http://localhost:*",
                        "http://192.168.122.*",
                        "https://192.168.122.*",
                        // Local dev via `ssh -L <local-ip>:8082:n1:8082`. The browser
                        // sends Origin http://<local-ip>:8082, which is not in the
                        // VM subnet above. Allow any host on the frontend ports.
                        "http://*:8082",
                        "https://*:8082",
                        "http://*:8083",
                        "https://*:8083",
                        "http://30.10.0.*",
                        "https://30.10.0.*",
                        "http://ad.cdp.bbt.sspu.edu.cn",
                        "https://ad.cdp.bbt.sspu.edu.cn",
                        "http://dine.cdp.bbt.sspu.edu.cn",
                        "https://dine.cdp.bbt.sspu.edu.cn",
                        "http://dashboard.cdp.bbt.sspu.edu.cn",
                        "https://dashboard.cdp.bbt.sspu.edu.cn"
                )
                .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
                .allowedHeaders("*")
                .allowCredentials(true)
                .maxAge(3600);
    }
}
