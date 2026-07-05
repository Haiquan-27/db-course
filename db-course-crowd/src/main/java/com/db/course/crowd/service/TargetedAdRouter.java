package com.db.course.crowd.service;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.common.dto.ServedAdVO;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 定向投放路由(@Primary):controller 注入 {@link TargetedAdService} 时优先拿到 Router,
 * Router 按 {@code X-Targeting-Backend} 请求头(写进 {@link StorageContext#getTargetingBackend()})
 * 选 polyglot 或 mysql 实现,默认 polyglot。照搬 {@link CrowdQueryRouter} 的模式。
 */
@Service
@Primary
public class TargetedAdRouter extends BackendRouter<TargetedAdService> implements TargetedAdService {
    public TargetedAdRouter(List<TargetedAdService> impls) { super(impls, "polyglot"); }

    private TargetedAdService pick() { return select(StorageContext.getTargetingBackend()); }

    @Override public ServedAdVO serveAd(String userId, String city, String mealTime) {
        return pick().serveAd(userId, city, mealTime);
    }

    @Override public String strategy() {
        return pick().strategy();
    }
}
