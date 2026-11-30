package com.db.course.analytics.support;

import com.db.course.analytics.monitor.AnalyticsMetrics;
import com.db.course.common.dto.ApiResponse;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * 把异常翻译成"调用方能据此干活"的响应。
 *
 * <p>不用 Spring 默认的错误响应体：它和成功响应是两种形状（{@code {timestamp,status,error,path}}
 * vs {@code {code,message,data}}），前端就得为失败单独写一套解包逻辑 —— 而失败路径恰恰
 * 是最少被测试、最容易写出 bug 的那条。这里统一成 {@link ApiResponse}，前端一处解包。
 *
 * <p>三类分开处理，而不是一律 500：
 * <ul>
 *   <li>{@link IllegalArgumentException} → <b>400</b>。参数错了是调用方的问题，
 *       重试没有意义，消息里必须带上是哪个参数、值是什么。</li>
 *   <li>{@link IllegalStateException} → <b>503</b>。典型是 Spark Thrift Server 没配/连不上/
 *       并发已满：这是"依赖暂时不可用"，重试有意义。</li>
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

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResponse<Void>> internal(Exception e, HttpServletRequest req) {
        metrics.recordError("internal");
        log.error("500 {} {}", req.getMethod(), req.getRequestURI(), e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiResponse.fail(500, e.getClass().getSimpleName() + ": " + e.getMessage()));
    }
}
