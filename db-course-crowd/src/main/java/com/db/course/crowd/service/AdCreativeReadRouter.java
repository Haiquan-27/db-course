package com.db.course.crowd.service;

import com.db.course.common.config.BackendRouter;
import com.db.course.common.config.StorageContext;
import com.db.course.crowd.model.AdCreative;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Primary   // mongo/mysql-json/router 多个 AdCreativeReadService bean 中，controller 注入优先 Router
public class AdCreativeReadRouter extends BackendRouter<AdCreativeReadService> implements AdCreativeReadService {
    public AdCreativeReadRouter(List<AdCreativeReadService> impls) { super(impls, "mongo"); }

    private AdCreativeReadService pick() { return select(StorageContext.getAdBackend()); }

    @Override public AdCreative getCreative(String adId) {
        return pick().getCreative(adId);
    }
    @Override public List<AdCreative> listByAdvertiser(String advertiserId, int page, int size) {
        return pick().listByAdvertiser(advertiserId, page, size);
    }
    @Override public List<AdCreative> findActiveByContext(String city, String mealTime) {
        return pick().findActiveByContext(city, mealTime);
    }
}
