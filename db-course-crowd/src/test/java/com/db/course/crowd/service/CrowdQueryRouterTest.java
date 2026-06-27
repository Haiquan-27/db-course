package com.db.course.crowd.service;

import com.db.course.common.config.StorageContext;
import com.db.course.crowd.service.hbase.CrowdQueryServiceHBaseImpl;
import com.db.course.crowd.service.mysql.CrowdQueryServiceMysqlImpl;
import org.junit.jupiter.api.*;
import java.util.List;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class CrowdQueryRouterTest {
    CrowdQueryService hbase = mock(CrowdQueryServiceHBaseImpl.class);
    CrowdQueryService mysql = mock(CrowdQueryServiceMysqlImpl.class);
    CrowdQueryRouter router = new CrowdQueryRouter(List.of(hbase, mysql));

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
