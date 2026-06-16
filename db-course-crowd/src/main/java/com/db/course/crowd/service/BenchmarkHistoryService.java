package com.db.course.crowd.service;

import com.db.course.common.dto.BenchmarkItem;
import com.db.course.common.entity.BenchmarkHistory;

import java.util.List;
import java.util.Map;

public interface BenchmarkHistoryService {

    void saveBenchmarkResults(String crowdId, List<BenchmarkItem> items, Map<String, String> summary);

    List<BenchmarkHistory> listRecent(int limit);

    /**
     * Persist a single benchmark history record. Used by the stress-test
     * endpoint where each run produces one aggregated record per backend.
     *
     * @param history the record to save (id will be set by DB on insert)
     */
    void save(BenchmarkHistory history);
}
