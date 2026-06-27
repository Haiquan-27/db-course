package com.db.course.crowd.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.crowd.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class StorageBenchmarkInterceptorTest {
    @Mock DefaultBackendService defaults;
    @Mock HttpServletRequest req;
    @Mock HttpServletResponse resp;
    StorageBenchmarkInterceptor ic;

    @BeforeEach void setup(){ ic = new StorageBenchmarkInterceptor(defaults); }
    @AfterEach void clear(){ StorageContext.clear(); }

    @Test void concreteHeaderWins() {
        when(req.getHeader("X-Crowd-Backend")).thenReturn("mysql");
        when(req.getHeader("X-Student-Id")).thenReturn(null);
        ic.preHandle(req, resp, new Object());
        assertEquals("mysql", StorageContext.getCrowdBackend());
    }
    @Test void studentIdFallsBackToStudentDefault() {
        when(req.getHeader("X-Crowd-Backend")).thenReturn(null);
        when(req.getHeader("X-Student-Id")).thenReturn("stu1");
        when(defaults.getCrowd("stu1")).thenReturn("hbase");
        ic.preHandle(req, resp, new Object());
        assertEquals("stu1", StorageContext.getStudentId());
        assertEquals("hbase", StorageContext.getCrowdBackend());
    }
    @Test void noHeaderNoSidFallsBackToPublicDefault() {
        when(req.getHeader("X-Crowd-Backend")).thenReturn(null);
        when(req.getHeader("X-Student-Id")).thenReturn(null);
        when(defaults.getCrowdPublic()).thenReturn("hbase");
        ic.preHandle(req, resp, new Object());
        assertEquals("hbase", StorageContext.getCrowdBackend());
    }
}
