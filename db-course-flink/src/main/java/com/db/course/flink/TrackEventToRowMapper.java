package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.functions.MapFunction;

/**
 * TrackEvent（Kafka 里的 DTO）→ TrackEventRow（ods.track_stream 的行）。
 *
 * 只做"改名 + 取字段"，不做任何解析或转换：
 *   eventType    → event_name      回到数据集的公开列名（回放器改过去，这里改回来）
 *   extraData    → properties      同上
 *   其余字段同名直传
 * eventTime 用 toString() 转成 ISO 串 —— LocalDateTime.toString() 对带毫秒的值
 * 正好输出 '2025-11-26T12:34:42'（毫秒为 0 时会省掉 '.000'，
 * 而 ods.events 的 event_time 在批腿是 TIMESTAMP，两边最终都靠 DWD 的 cast 归一，
 * 所以这里不需要为了格式好看去补零）。
 */
public class TrackEventToRowMapper implements MapFunction<TrackEvent, TrackEventRow> {

    private static final long serialVersionUID = 1L;

    @Override
    public TrackEventRow map(TrackEvent e) {
        if (e == null) {
            return null;
        }

        TrackEventRow r = new TrackEventRow();
        r.event_id = e.getEventId();
        r.event_name = e.getEventType();
        r.event_time = e.getEventTime() != null ? e.getEventTime().toString() : null;
        r.user_id = e.getUserId();
        r.device_id = e.getDeviceId();
        r.session_id = e.getSessionId();
        r.page_name = e.getPageName();
        r.page_url = e.getPageUrl();
        r.element_id = e.getElementId();
        r.restaurant_id = e.getRestaurantId();
        r.item_id = e.getItemId();
        r.duration_ms = e.getDurationMs();
        r.referrer = e.getReferrer();
        r.utm_source = e.getUtmSource();
        r.utm_medium = e.getUtmMedium();
        r.utm_campaign = e.getUtmCampaign();
        r.city = e.getCity();
        r.province = e.getProvince();
        r.district = e.getDistrict();
        r.device_type = e.getDeviceType();
        r.os_type = e.getOsType();
        r.app_version = e.getAppVersion();
        r.properties = e.getExtraData();

        // 富化列：由 DimEnrichmentFunction 在链条前面盖好，这里原样带走。
        // 加在这里而不是在 DimEnrichmentFunction 里一次成型，是为了让
        // Kafka track-clean 也能带上这些属性 —— 下游消费者看到的和落盘的一致。
        r.user_city = e.getUserCity();
        r.user_gender = e.getUserGender();
        r.user_price_level = e.getUserPriceLevel();
        r.register_channel = e.getRegisterChannel();
        r.restaurant_cuisine = e.getRestaurantCuisine();
        // 身份归一：事件没有 user_id 时由 DimEnrichmentFunction 按 device_id 补出来的用户。
        // 单独一列，不覆盖 user_id —— 匿名与否要留在数据里。
        r.user_id_mapped = e.getUserIdMapped();
        return r;
    }
}
