package com.db.course.crowd.service;

import com.db.course.common.dto.BenchmarkItem;
import com.db.course.common.entity.BenchmarkHistory;

import java.util.List;
import java.util.Map;

public interface BenchmarkHistoryService {

    void saveBenchmarkResults(String crowdId, List<BenchmarkItem> items, Map<String, String> summary);

    List<BenchmarkHistory> listRecent(int limit);
}
