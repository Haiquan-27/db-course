package com.db.course.dining.aspect;

import com.db.course.common.annotation.TrackEventLog;
import com.db.course.common.dto.TrackEventRequest;
import com.db.course.common.utils.JsonUtils;
import com.db.course.dining.service.TrackService;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.AfterReturning;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

/**
 * AOP aspect that processes @TrackEventLog annotations.
 * When a method annotated with @TrackEventLog returns successfully,
 * a track event is generated and logged to the event pipeline.
 */
@Aspect
@Component
@Slf4j
@RequiredArgsConstructor
public class TrackEventLogAspect {

    private final TrackService trackService;

    @AfterReturning(pointcut = "@annotation(trackEventLog)", returning = "result")
    public void afterReturning(TrackEventLog trackEventLog, Object result) {
        try {
            String eventType = trackEventLog.value();
            if (eventType.isEmpty()) {
                return;
            }

            TrackEventRequest request = new TrackEventRequest();
            request.setEventType(eventType);
            request.setEventTime(LocalDateTime.now());

            // Generate a synthetic device_id for server-side events
            request.setDeviceId("d_server");

            // Enrich with IP and User-Agent from HTTP request context
            ServletRequestAttributes attrs =
                    (ServletRequestAttributes) RequestContextHolder.getRequestAttributes();
            if (attrs != null) {
                HttpServletRequest httpRequest = attrs.getRequest();
                String ip = httpRequest.getHeader("X-Forwarded-For");
                if (ip != null && !ip.isBlank()) {
                    ip = ip.split(",")[0].trim();
                } else {
                    ip = httpRequest.getRemoteAddr();
                }
                request.setIp(ip);
                request.setUserAgent(httpRequest.getHeader("User-Agent"));

                // Extract user_id from request attributes or path variables
                Object userIdAttr = httpRequest.getAttribute("userId");
                if (userIdAttr != null) {
                    request.setUserId(userIdAttr.toString());
                }
            }

            // Include method parameters as extra_data if configured
            if (trackEventLog.includeParams()) {
                Map<String, Object> extraData = new HashMap<>();
                extraData.put("source", "aop");
                String[] tags = trackEventLog.tags();
                if (tags.length > 0) {
                    extraData.put("tags", String.join(",", tags));
                }
                // Add result info if available
                if (result != null) {
                    extraData.put("result_type", result.getClass().getSimpleName());
                }
                request.setExtraData(JsonUtils.toJson(extraData));
            }

            trackService.receiveEvent(request);
        } catch (Exception e) {
            log.warn("Failed to log track event via AOP: {}", e.getMessage());
        }
    }
}
