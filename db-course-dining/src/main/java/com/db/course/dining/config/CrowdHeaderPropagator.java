package com.db.course.dining.config;

import com.db.course.common.config.StorageContext;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * 把当前请求的 crowd 维度 header 透传到 dining→crowd 的 HTTP 调用。
 * dining-api 自身不消费这些 header —— 只转发，便于 crowd-api 在被 dining 调用时
 * 仍然能感知到调用方期望的 crowd/graph/ad 后端。
 */
@Component
public class CrowdHeaderPropagator implements ClientHttpRequestInterceptor {
    @Override
    public ClientHttpResponse intercept(HttpRequest req, byte[] body, ClientHttpRequestExecution exec) throws IOException {
        String c = StorageContext.getCrowdBackend();
        String g = StorageContext.getGraphBackend();
        String a = StorageContext.getAdBackend();
        String sid = StorageContext.getStudentId();
        if (c != null) req.getHeaders().set("X-Crowd-Backend", c);
        if (g != null) req.getHeaders().set("X-Graph-Backend", g);
        if (a != null) req.getHeaders().set("X-Ad-Backend", a);
        if (sid != null) req.getHeaders().set("X-Student-Id", sid);
        return exec.execute(req, body);
    }
}
