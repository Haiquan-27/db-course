package com.db.course.dining.interceptor;

import com.db.course.common.config.StorageContext;
import com.db.course.dining.config.DefaultBackendService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class StorageContextInterceptorTest {
    @Mock DefaultBackendService defaults;
    @Mock HttpServletRequest req;
    @Mock HttpServletResponse resp;
    StorageContextInterceptor ic;

    @BeforeEach void setup() { ic = new StorageContextInterceptor(defaults); }
    @AfterEach void clear() { StorageContext.clear(); }

    @Test void headerWins() {
        when(req.getHeader("X-Dining-Cache")).thenReturn("nocached");
        ic.preHandle(req, resp, new Object());
        assertEquals("nocached", StorageContext.getDiningCache());
    }
    @Test void missingHeaderFallsBackToDefault() {
        when(req.getHeader("X-Dining-Cache")).thenReturn(null);
        when(defaults.getPublic("dining")).thenReturn("cached");
        ic.preHandle(req, resp, new Object());
        assertEquals("cached", StorageContext.getDiningCache());
    }
}
