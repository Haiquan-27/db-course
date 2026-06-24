package com.db.course.dining.service;

import com.db.course.dining.service.impl.HomePageServiceImpl;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class AdBannerUrlTest {
    @Test
    void imageUrlDerivedFromAdId() {
        String aid = "ad_adv_00000001_camp_00000001";
        assertEquals("/img/ad/ad_adv_00000001_camp_00000001_banner.jpg",
            HomePageServiceImpl.imageUrlFor(aid));
    }

    @Test
    void videoUrlDerivedFromAdId() {
        String aid = "ad_adv_00000002_camp_00000003";
        assertEquals("/video/ad/ad_adv_00000002_camp_00000003_promo.mp4",
            HomePageServiceImpl.videoUrlFor(aid));
    }
}
