package com.db.course.dining.service.impl;

/**
 * 首页广告素材 URL 派生规则。原本在 HomePageServiceImpl 上的 static 方法，
 * impl 拆分后下沉到此处（删除 HomePageServiceImpl 时仍保留对外签名）。
 */
public final class HomePageAdUrlUtil {

    private HomePageAdUrlUtil() {}

    public static String imageUrlFor(String adId) {
        return "/img/ad/" + adId + "_banner.jpg";
    }

    public static String videoUrlFor(String adId) {
        return "/video/ad/" + adId + "_promo.mp4";
    }
}
