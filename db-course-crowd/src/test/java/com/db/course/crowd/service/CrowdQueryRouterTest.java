package com.db.course.crowd.service;

import com.db.course.common.config.StorageContext;
import com.db.course.crowd.monitor.CrowdMetrics;
import com.db.course.crowd.service.hbase.CrowdQueryServiceHBaseImpl;
import com.db.course.crowd.service.mysql.CrowdQueryServiceMysqlImpl;
import org.junit.jupiter.api.*;
import java.util.List;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class CrowdQueryRouterTest {
    CrowdQueryService hbase = mock(CrowdQueryServiceHBaseImpl.class);
    CrowdQueryService mysql = mock(CrowdQueryServiceMysqlImpl.class);
    CrowdMetrics crowdMetrics = mock(CrowdMetrics.class);   // recordQuery/Export 等空实现，不影响路由断言
    CrowdQueryRouter router = new CrowdQueryRouter(List.of(hbase, mysql), crowdMetrics);

    @AfterEach void clear(){ StorageContext.clear(); }

    @Test void routesByCrowdBackend() {
        StorageContext.setCrowdBackend("mysql");
        router.getCrowdById("c1", 1, 10);
        verify(mysql).getCrowdById("c1", 1, 10);
        verify(hbase, never()).getCrowdById(any(), anyInt(), anyInt());
    }
    @Test void defaultsToHbase() {
        StorageContext.setCrowdBackend(null);
        router.getCrowdById("c1", 1, 10);
        verify(hbase).getCrowdById("c1", 1, 10);
    }
}
