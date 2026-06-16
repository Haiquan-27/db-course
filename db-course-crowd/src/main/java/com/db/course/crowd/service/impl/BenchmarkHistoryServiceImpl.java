package com.db.course.crowd.service.impl;

import com.db.course.common.dto.BenchmarkItem;
import com.db.course.common.entity.BenchmarkHistory;
import com.db.course.common.utils.JsonUtils;
import com.db.course.crowd.mapper.BenchmarkHistoryMapper;
import com.db.course.crowd.service.BenchmarkHistoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class BenchmarkHistoryServiceImpl implements BenchmarkHistoryService {

    private final BenchmarkHistoryMapper benchmarkHistoryMapper;

    @Override
    public void saveBenchmarkResults(String crowdId, List<BenchmarkItem> items, Map<String, String> summary) {
        if (items == null || items.isEmpty()) {
            return;
        }

        String summaryJson = summary != null && !summary.isEmpty() ? JsonUtils.toJson(summary) : null;
        LocalDateTime now = LocalDateTime.now();

        List<BenchmarkHistory> records = new ArrayList<>();
        for (BenchmarkItem item : items) {
            records.add(BenchmarkHistory.builder()
                    .crowdId(crowdId)
                    .backend(item.getBackend())
                    .operation(item.getOperation())
                    .latencyMs(item.getLatencyMs())
                    .summaryJson(summaryJson)
                    .runTime(now)
                    .build());
        }

        benchmarkHistoryMapper.insertBatch(records);
        log.info("Saved {} benchmark history records for crowdId={}", records.size(), crowdId);
    }

    @Override
    public List<BenchmarkHistory> listRecent(int limit) {
        return benchmarkHistoryMapper.selectRecent(limit);
    }

    @Override
    public void save(BenchmarkHistory history) {
        if (history == null) {
            return;
        }
        if (history.getRunTime() == null) {
            history.setRunTime(LocalDateTime.now());
        }
        benchmarkHistoryMapper.insert(history);
    }
}
