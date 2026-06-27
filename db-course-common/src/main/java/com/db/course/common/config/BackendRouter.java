package com.db.course.common.config;

import com.db.course.common.annotation.StorageBackend;
import org.springframework.core.annotation.AnnotationUtils;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 抽象路由基类：从注入的全部 impl 中，按 @StorageBackend 注解值选出当前后端对应的实现。
 * Router 子类自身不标注 @StorageBackend，因此不会被选入 implsByBackend（避免自循环）。
 * select(backend) 找不到时回落 defaultBackend。
 */
public abstract class BackendRouter<T> {

    private final Map<String, T> implsByBackend;
    private final String defaultBackend;

    protected BackendRouter(List<T> impls, String defaultBackend) {
        this.defaultBackend = defaultBackend;
        this.implsByBackend = impls.stream()
                .filter(i -> AnnotationUtils.findAnnotation(i.getClass(), StorageBackend.class) != null)
                .collect(Collectors.toMap(
                        i -> AnnotationUtils.findAnnotation(i.getClass(), StorageBackend.class).value(),
                        Function.identity()));
    }

    protected T select(String backend) {
        if (backend != null && implsByBackend.containsKey(backend)) {
            return implsByBackend.get(backend);
        }
        return implsByBackend.get(defaultBackend);
    }
}
