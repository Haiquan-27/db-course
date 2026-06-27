package com.db.course.dining.service.impl;

import com.db.course.common.config.StorageContext;
import com.db.course.dining.service.impl.cache.RestaurantServiceCacheImpl;
import com.db.course.dining.service.impl.scan.RestaurantServiceScanImpl;
import org.junit.jupiter.api.*;

import java.util.List;

import static org.mockito.Mockito.*;

class RestaurantServiceRouterTest {
    RestaurantServiceCacheImpl cached = mock(RestaurantServiceCacheImpl.class);
    RestaurantServiceScanImpl scan = mock(RestaurantServiceScanImpl.class);
    RestaurantServiceRouter router = new RestaurantServiceRouter(List.of(cached, scan));

    @AfterEach
    void clear() { StorageContext.clear(); }

    @Test
    void routesToCacheWhenCached() {
        StorageContext.setDiningCache("cached");
        router.getDetail("r1");
        verify(cached).getDetail("r1");
        verify(scan, never()).getDetail(any());
    }

    @Test
    void routesToScanWhenNocached() {
        StorageContext.setDiningCache("nocached");
        router.getSuggestions("noodle");
        verify(scan).getSuggestions("noodle");
        verify(cached, never()).getSuggestions(any());
    }

    @Test
    void defaultsToCacheWhenUnset() {
        // StorageContext.getDiningCache() == null -> select 回落 defaultBackend="cached"
        router.getMenu("r1", null);
        verify(cached).getMenu("r1", null);
        verify(scan, never()).getMenu(any(), any());
    }
}
