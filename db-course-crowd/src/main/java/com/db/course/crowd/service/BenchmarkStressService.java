package com.db.course.crowd.service;

import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;

/**
 * Service for running repeated stress tests against a single storage backend
 * (e.g. crowd-hbase vs crowd-mysql) and computing latency statistics.
 *
 * <p>Unlike {@code BenchmarkController}'s compare mode (which runs one shot per
 * active backend), this service runs N iterations against one selected backend
 * to surface tail latency (P95/P99), error rate, and a coarse histogram.
 */
public interface BenchmarkStressService {

    /**
     * Run the given request's backend N times and return latency statistics.
     *
     * @param request contains backend header, crowd_id/user_id, iterations
     * @return latency stats: p50/p95/p99/min/max/avg/stddev + histogram
     * @throws IllegalArgumentException if backend unknown or params invalid
     */
    BenchmarkStressResult run(BenchmarkStressRequest request);
}
