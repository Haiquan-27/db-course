package com.db.course.crowd.service;

import com.db.course.common.dto.BenchmarkStressRequest;
import com.db.course.common.dto.BenchmarkStressResult;
import com.db.course.common.entity.BenchmarkHistory;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.impl.BenchmarkStressServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class BenchmarkStressServiceImplTest {

    private CrowdQueryService crowdHbase;
    private CrowdQueryService crowdMysql;
    private RecQueryService recMysql;
    private CrowdMetrics crowdMetrics;
    private BenchmarkHistoryService historyService;
    private BenchmarkStressServiceImpl service;

    @BeforeEach
    void setUp() {
        crowdHbase = mock(CrowdQueryService.class);
        crowdMysql = mock(CrowdQueryService.class);
        recMysql = mock(RecQueryService.class);
        crowdMetrics = mock(CrowdMetrics.class);
        historyService = mock(BenchmarkHistoryService.class);

        Map<String, CrowdQueryService> crowdMap = Map.of(
                "crowd-hbase", crowdHbase,
                "crowd-mysql", crowdMysql);
        Map<String, RecQueryService> recMap = Map.of("rec-mysql", recMysql);
        Map<String, GraphQueryService> graphMap = Map.of();
        Map<String, AdCreativeReadService> adMap = Map.of();
        Map<String, TargetedAdService> targetedAdMap = Map.of();

        service = new BenchmarkStressServiceImpl(
                crowdMap, recMap, graphMap, adMap, targetedAdMap, crowdMetrics, historyService);
    }

    @Test
    void shouldRejectUnknownBackend() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("unknown-xxx").iterations(10).build();
        assertThatThrownBy(() -> service.run(req))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown backend");
    }

    @Test
    void shouldRejectIterationsOutOfRange() {
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-hbase").iterations(0).build();
        assertThatThrownBy(() -> service.run(req))
                .isInstanceOf(IllegalArgumentException.class);

        BenchmarkStressRequest req2 = BenchmarkStressRequest.builder()
                .backend("crowd-hbase").iterations(1001).build();
        assertThatThrownBy(() -> service.run(req2))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldRunCrowdHbaseIterationsTimes() {
        when(crowdHbase.getCrowdById(anyString(), anyInt(), anyInt()))
                .thenReturn(new com.db.course.common.dto.CrowdQueryResponse());
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-hbase")
                .crowdId("crowd_test")
                .iterations(20)
                .build();
        BenchmarkStressResult result = service.run(req);
        // 1 warmup + 20 measured iterations = 21 total calls
        verify(crowdHbase, times(21)).getCrowdById(anyString(), anyInt(), anyInt());
        assertThat(result.getIterations()).isEqualTo(20);
        assertThat(result.getErrors()).isEqualTo(0);
        assertThat(result.getP50()).isGreaterThanOrEqualTo(0.0);
        verify(historyService, times(1)).save(any(BenchmarkHistory.class));
    }

    @Test
    void shouldCountErrorsButContinue() {
        when(crowdHbase.getCrowdById(anyString(), anyInt(), anyInt()))
                .thenThrow(new RuntimeException("boom"));
        BenchmarkStressRequest req = BenchmarkStressRequest.builder()
                .backend("crowd-hbase").crowdId("crowd_err").iterations(5).build();
        BenchmarkStressResult result = service.run(req);
        // 1 warmup (ignored error) + 5 measured errors
        assertThat(result.getErrors()).isEqualTo(5);
        assertThat(result.getIterations()).isEqualTo(5);
    }

    @Test
    void shouldComputePercentilesCorrectly() {
        // Given 10 latencies [1..10] ms
        java.util.List<Long> latencies = new java.util.ArrayList<>();
        for (long i = 1; i <= 10; i++) latencies.add(i);

        com.db.course.common.dto.BenchmarkStressResult result =
                com.db.course.crowd.service.impl.BenchmarkStressServiceImpl.computeStats(
                        "crowd-test", 10, 0, latencies);

        assertThat(result.getMin()).isEqualTo(1.0);
        assertThat(result.getMax()).isEqualTo(10.0);
        assertThat(result.getAvg()).isEqualTo(5.5);
        // P50 = linear interp at pos 4.5 = 5 + 0.5*(6-5) = 5.5
        assertThat(result.getP50()).isEqualTo(5.5);
        // P95 = pos 8.55 = 9 + 0.55*(10-9) = 9.55
        assertThat(result.getP95()).isCloseTo(9.55, org.assertj.core.data.Percentage.withPercentage(0.1));
    }
}
