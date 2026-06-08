package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import com.db.course.flink.utils.Ip2CityResolver;
import com.db.course.flink.utils.UserAgentParser;
import org.apache.flink.api.common.functions.MapFunction;

/**
 * Enriches TrackEvent records by resolving missing fields.
 * - Resolves city from IP when city is null and IP is present.
 * - Detects device_type and os_type from userAgent when not already set.
 */
public class EnrichmentFunction implements MapFunction<TrackEvent, TrackEvent> {

    private static final long serialVersionUID = 1L;

    @Override
    public TrackEvent map(TrackEvent event) {
        if (event == null) {
            return null;
        }

        // Resolve city from IP if missing
        if (event.getCity() == null && event.getIp() != null && !event.getIp().isEmpty()) {
            String city = Ip2CityResolver.resolve(event.getIp());
            event.setCity(city);
        }

        // Detect device type from user agent if missing
        if ((event.getDeviceType() == null || event.getDeviceType().isEmpty())
                && event.getUserAgent() != null && !event.getUserAgent().isEmpty()) {
            event.setDeviceType(UserAgentParser.detectDeviceType(event.getUserAgent()));
            event.setOsType(UserAgentParser.detectOsType(event.getUserAgent()));
        }

        return event;
    }
}
