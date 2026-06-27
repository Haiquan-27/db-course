package com.db.course.dining.service.impl;

import com.db.course.common.config.StorageContext;
import com.db.course.dining.service.impl.cache.MenuServiceCacheImpl;
import com.db.course.dining.service.impl.scan.MenuServiceScanImpl;
import org.junit.jupiter.api.*;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MenuServiceRouterTest {
    MenuServiceCacheImpl cached = mock(MenuServiceCacheImpl.class);
    MenuServiceScanImpl scan = mock(MenuServiceScanImpl.class);
    MenuServiceRouter router = new MenuServiceRouter(List.of(cached, scan));

    @AfterEach
    void clear() {
        StorageContext.clear();
    }

    @Test
    void routesToCacheWhenCached() {
        StorageContext.setDiningCache("cached");
        when(cached.getHotDishes("sh", 10)).thenReturn(List.of());
        router.getHotDishes("sh", 10);
        verify(cached).getHotDishes("sh", 10);
        verify(scan, never()).getHotDishes(any(), anyInt());
    }

    @Test
    void routesToScanWhenNocached() {
        StorageContext.setDiningCache("nocached");
        router.getHotDishes("sh", 10);
        verify(scan).getHotDishes("sh", 10);
        verify(cached, never()).getHotDishes(any(), anyInt());
    }
}
