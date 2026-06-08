package com.db.course.flink.utils;

/**
 * Simple user-agent parser that detects device type and OS type
 * from a User-Agent string using keyword matching.
 */
public class UserAgentParser {

    private UserAgentParser() {
        // utility class
    }

    /**
     * Detect device type from User-Agent string.
     *
     * @param userAgent raw User-Agent header value
     * @return "mobile", "tablet", "desktop", or "unknown"
     */
    public static String detectDeviceType(String userAgent) {
        if (userAgent == null || userAgent.isEmpty()) {
            return "unknown";
        }
        String ua = userAgent.toLowerCase();

        // Check tablet first (iPad, Android tablets)
        if (ua.contains("ipad")
                || ua.contains("playbook")
                || ua.contains("tablet")
                || (ua.contains("android") && !ua.contains("mobile"))) {
            return "tablet";
        }

        // Mobile detection
        if (ua.contains("iphone")
                || ua.contains("ipod")
                || ua.contains("android")
                || ua.contains("mobile")
                || ua.contains("blackberry")
                || ua.contains("windows phone")
                || ua.contains("opera mini")
                || ua.contains("iemobile")) {
            return "mobile";
        }

        return "desktop";
    }

    /**
     * Detect operating system from User-Agent string.
     *
     * @param userAgent raw User-Agent header value
     * @return "ios", "android", "windows", "mac", or "other"
     */
    public static String detectOsType(String userAgent) {
        if (userAgent == null || userAgent.isEmpty()) {
            return "other";
        }
        String ua = userAgent.toLowerCase();

        if (ua.contains("android")) {
            return "android";
        }
        if (ua.contains("iphone") || ua.contains("ipad") || ua.contains("ipod")) {
            return "ios";
        }
        if (ua.contains("windows")) {
            return "windows";
        }
        if (ua.contains("mac os") || ua.contains("macintosh")) {
            return "mac";
        }
        return "other";
    }
}
