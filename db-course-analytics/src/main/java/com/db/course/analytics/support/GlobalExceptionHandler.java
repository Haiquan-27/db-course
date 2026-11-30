package com.db.course.analytics.support;

import com.db.course.analytics.monitor.AnalyticsMetrics;
import com.db.course.common.dto.ApiResponse;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

/**
 * 把异常翻译成"调用方能据此干活"的响应。
 *
 * <p>不用 Spring 默认的错误响应体：它和成功响应是两种形状（{@code {timestamp,status,error,path}}
 * vs {@code {code,message,data}}），前端就得为失败单独写一套解包逻辑 —— 而失败路径恰恰
 * 是最少被测试、最容易写出 bug 的那条。这里统一成 {@link ApiResponse}，前端一处解包。
 *
 * <p>按"调用方该做什么"分类，而不是一律 500：
 * <ul>
 *   <li>{@link IllegalArgumentException} → <b>400</b>。参数错了是调用方的问题，
 *       重试没有意义，消息里必须带上是哪个参数、值是什么。</li>
 *   <li>{@link IllegalStateException} → <b>503</b>。典型是 Spark Thrift Server 没配/连不上/
 *       并发已满：这是"依赖暂时不可用"，重试有意义。</li>
 *   <li>路径不存在 → <b>404</b>、方法不对 → <b>405</b>。它们是调用方写错了 URL，
 *       不是服务端故障；不单独处理会被下面的兜底吞成 500。</li>
 *   <li>其它 → <b>500</b>。日志里打全栈，响应里只给类名和消息 —— 堆栈不进响应体，
 *       它是给运维看的，放在响应里只会让前端把内部类名展示到页面上。</li>
 * </ul>
 */
@Slf4j
@RestControllerAdvice
@RequiredArgsConstructor
public class GlobalExceptionHandler {

    private final AnalyticsMetrics metrics;

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ApiResponse<Void>> badRequest(IllegalArgumentException e,
                                                        HttpServletRequest req) {
        metrics.recordError("bad_request");
        log.warn("400 {} {}: {}", req.getMethod(), req.getRequestURI(), e.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ApiResponse.fail(400, e.getMessage()));
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<ApiResponse<Void>> unavailable(IllegalStateException e,
                                                         HttpServletRequest req) {
        metrics.recordError("unavailable");
        log.warn("503 {} {}: {}", req.getMethod(), req.getRequestURI(), e.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(ApiResponse.fail(503, e.getMessage()));
    }

    /** 少了必填 query 参数 / 参数类型不对，都是 400，且要说清是哪一个。 */
    @ExceptionHandler({MissingServletRequestParameterException.class,
                       MethodArgumentTypeMismatchException.class})
    public ResponseEntity<ApiResponse<Void>> badParameter(Exception e, HttpServletRequest req) {
        metrics.recordError("bad_request");
        log.warn("400 {} {}: {}", req.getMethod(), req.getRequestURI(), e.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ApiResponse.fail(400, e.getMessage()));
    }

    /**
     * 路径不存在 —— 调用方把 URL 写错了，**不是**服务端故障。
     *
     * <p>Spring 6 对它抛 {@link NoResourceFoundException}（静态资源查找失败），
     * 不单独处理就会落进下面的 {@code Exception} 兜底，变成 500 +
     * {@code recordError("internal")}：一个拼错路径的前端请求（或者任何在扫
     * /actuator、/api 的爬虫）都会污染错误率指标，而运维看到 500 会先去查服务。
     */
    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ApiResponse<Void>> notFound(NoResourceFoundException e,
                                                     HttpServletRequest req) {
        metrics.recordError("not_found");
        // 用 debug：404 是常态流量，warn 会把日志刷满。
        log.debug("404 {} {}", req.getMethod(), req.getRequestURI());
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ApiResponse.fail(404, "接口不存在: " + req.getRequestURI()));
    }

    /** 路径在、方法不对 —— 405，并把支持的 {@code Allow} 头带回去（这时它最有用）。 */
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<ApiResponse<Void>> methodNotAllowed(HttpRequestMethodNotSupportedException e,
                                                             HttpServletRequest req) {
        metrics.recordError("method_not_allowed");
        log.warn("405 {} {}: {}", req.getMethod(), req.getRequestURI(), e.getMessage());
        HttpHeaders headers = new HttpHeaders();
        if (e.getSupportedHttpMethods() != null) {
            headers.setAllow(e.getSupportedHttpMethods());
        }
        return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED)
                .headers(headers)
                .body(ApiResponse.fail(405, e.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResponse<Void>> internal(Exception e, HttpServletRequest req) {
        metrics.recordError("internal");
        log.error("500 {} {}", req.getMethod(), req.getRequestURI(), e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiResponse.fail(500, e.getClass().getSimpleName() + ": " + e.getMessage()));
    }
}
