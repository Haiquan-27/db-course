package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 实时腿的事件 DTO —— Kafka 消息体，也是 Flink 算子链里流动的那条记录。
 *
 * 字段来源分两段：
 *   1) 前半段由**回放器**从数据集的 CSV 映射而来。列名大多保持数据集的公开列名，
 *      只有两处改名（回放器 src/mapping.js 的 RENAME，改名的唯一位置）：
 *        event_name → eventType（JSON 里的 event_type）
 *        properties → extraData（JSON 里的 extra_data）
 *      改名的理由：这两个名字在 Flink / Hive / Spark 生态里是通用叫法，
 *      而 event_name/properties 是这套数据集特有的；改名只此一处，贴源层（ods.events）
 *      仍然用数据集原名，对账时逐列能对上。
 *      数据集里没有 ip / user_agent（那是原模拟器造的字段），所以这里也没有。
 *   2) 后半段（user* / registerChannel / restaurantCuisine）由
 *      {@code DimEnrichmentFunction} 在 Flink 里用 HBase 点查盖上 ——
 *      这是用户口径里的 "通过 hbase 进行用户属性和用户行为的 id-mapping"。
 *      没查到就是 null，不是空串：null 表示"这条没富化上"，空串表示"属性本身就是空"。
 *
 * 反序列化遇到不认识的字段直接忽略（{@code @JsonIgnoreProperties(ignoreUnknown=true)}）：
 * 回放器先于作业升级、或数据集加列时，作业不该因为多一个字段就全量丢消息。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class TrackEvent {

    // ---------- 事件自身（回放器直出）----------

    @JsonProperty("event_id")
    private String eventId;

    /** 数据集的 event_name：page_view/click/scroll/search/filter_change/add_to_cart/form_submit/pay/refund/js_error */
    @JsonProperty("event_type")
    private String eventType;

    /**
     * 事件时间（UTC）。
     * 分片到毫秒是刻意的：Flink 侧按这个模式反序列化，回放器也按这个模式补零
     * （'2025-11-26 12:34:42' → '2025-11-26T12:34:42.000'）。两侧模式必须一致，
     * 改一处要改两处，否则整个作业会因为解析失败把消息全丢成 null。
     */
    @JsonProperty("event_time")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS")
    private LocalDateTime eventTime;

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("device_id")
    private String deviceId;

    @JsonProperty("session_id")
    private String sessionId;

    /** 逻辑页面名：home/search/restaurant_detail/menu…（page_url 是具体路径） */
    @JsonProperty("page_name")
    private String pageName;

    @JsonProperty("page_url")
    private String pageUrl;

    @JsonProperty("element_id")
    private String elementId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    @JsonProperty("item_id")
    private String itemId;

    /** 停留时长；点击类事件为 0 */
    @JsonProperty("duration_ms")
    private Integer durationMs;

    private String referrer;

    @JsonProperty("utm_source")
    private String utmSource;

    @JsonProperty("utm_medium")
    private String utmMedium;

    @JsonProperty("utm_campaign")
    private String utmCampaign;

    private String city;

    /** 数据集在事件里冗余了省市县 —— 与 HBase dim:user 里的用户常驻地不是一回事 */
    private String province;

    private String district;

    @JsonProperty("device_type")
    private String deviceType;

    @JsonProperty("os_type")
    private String osType;

    @JsonProperty("app_version")
    private String appVersion;

    /** 数据集的 properties：事件特有载荷，JSON 字符串（原样透传，不解析） */
    @JsonProperty("extra_data")
    private String extraData;

    // ---------- HBase id-mapping 盖上的用户/餐厅属性 ----------

    /** ← dim:user.city（用户常驻地，不是本次事件的定位 city） */
    @JsonProperty("user_city")
    private String userCity;

    /** ← dim:user.gender */
    @JsonProperty("user_gender")
    private String userGender;

    /** ← dim:user.price_level，1(低)-5(高) */
    @JsonProperty("user_price_level")
    private Integer userPriceLevel;

    /** ← dim:user.register_channel：app_store/wechat_mini/h5/web/friend_invite */
    @JsonProperty("register_channel")
    private String registerChannel;

    /** ← dim:restaurant.cuisine */
    @JsonProperty("restaurant_cuisine")
    private String restaurantCuisine;

    /**
     * ← dim:id_map.user_id：事件本身没有 user_id 时，按 device_id 从映射表补回的用户。
     *
     * **不覆盖 {@link #userId}**，另起一列：这样"这条记录是匿名会话"（user_id 为空）
     * 和"这条记录的身份是算出来的"（user_id_mapped 非空）两件事都能看见、都能审计。
     * 下游 DWD 用 {@code COALESCE(user_id, user_id_mapped)} 得到有效身份。
     *
     * 补不回来就是 null —— 只补有证据的，不编造。
     */
    @JsonProperty("user_id_mapped")
    private String userIdMapped;

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    /** Serialize to JSON string (Kafka track-clean sink). */
    public String toJson() {
        try {
            return JSON_MAPPER.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize TrackEvent to JSON", e);
        }
    }
}
