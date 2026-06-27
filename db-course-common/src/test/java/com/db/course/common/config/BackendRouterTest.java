package com.db.course.common.config;

import com.db.course.common.annotation.StorageBackend;
import org.junit.jupiter.api.Test;
import java.util.Arrays;
import static org.junit.jupiter.api.Assertions.assertSame;

class BackendRouterTest {

    interface Demo {}
    @StorageBackend("a") static class ImplA implements Demo {}
    @StorageBackend("b") static class ImplB implements Demo {}
    static class NoAnnotation implements Demo {}   // Router 自己无注解，应被排除

    @Test
    void selectByBackendValue() {
        ImplA a = new ImplA(); ImplB b = new ImplB();
        BackendRouter<Demo> router = new BackendRouter<Demo>(Arrays.asList(a, b, new NoAnnotation()), "a") {};
        assertSame(a, router.select("a"));
        assertSame(b, router.select("b"));
    }

    @Test
    void fallsBackToDefaultWhenUnknown() {
        ImplA a = new ImplA(); ImplB b = new ImplB();
        BackendRouter<Demo> router = new BackendRouter<Demo>(Arrays.asList(a, b), "a") {};
        assertSame(a, router.select("zzz"));   // 未知值回落默认 a
    }
}
