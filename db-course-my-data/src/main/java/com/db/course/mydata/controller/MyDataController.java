package com.db.course.mydata.controller;

import com.db.course.common.dto.ApiResponse;
import com.db.course.mydata.dto.ByStoreVO;
import com.db.course.mydata.dto.MyDataStatsVO;
import com.db.course.mydata.dto.TrendPointVO;
import com.db.course.mydata.service.MyDataService;
import com.db.course.mydata.service.StudentIdValidator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * REST endpoints for the "我的数据" (my data volume) dashboard.
 *
 * <p>Identity flows in via the {@code X-Student-Id} header (injected by the
 * frontend axios interceptor). Each endpoint validates the id first and returns
 * HTTP 400 with a clear message when it is missing or malformed — validation
 * happens before any resource name is built, so an invalid id never reaches
 * SQL / Kafka / HDFS.
 */
@Slf4j
@RestController
@RequestMapping("/api/my-data")
@RequiredArgsConstructor
public class MyDataController {

    private final MyDataService myDataService;

    /** Aggregated overview shown as the top-row stat cards on the dashboard. */
    @GetMapping("/stats")
    public ApiResponse<MyDataStatsVO> getStats(
            @RequestHeader(value = "X-Student-Id", required = false) String studentId) {
        return ApiResponse.ok(myDataService.getStats(studentId));
    }

    /** Per-day trend (input/output rows + job run count) for the last N days. */
    @GetMapping("/trend")
    public ApiResponse<List<TrendPointVO>> getTrend(
            @RequestHeader(value = "X-Student-Id", required = false) String studentId,
            @RequestParam(value = "days", defaultValue = "7") int days) {
        return ApiResponse.ok(myDataService.getTrend(studentId, days));
    }

    /** Per-store detail: resolved names (db/topic/path/key) + the metric we read. */
    @GetMapping("/by-store")
    public ApiResponse<ByStoreVO> getByStore(
            @RequestHeader(value = "X-Student-Id", required = false) String studentId) {
        return ApiResponse.ok(myDataService.getByStore(studentId));
    }

    /**
     * Translate {@link IllegalArgumentException} thrown by the service (i.e. id
     * validation failures) into HTTP 400 with a structured body, so the
     * frontend can show the message in an {@code el-message}.
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> handleBadId(IllegalArgumentException ex) {
        log.debug("[my-data] bad request: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of(
                "code", -1,
                "message", ex.getMessage(),
                "data", (Object) null
        ));
    }
}
