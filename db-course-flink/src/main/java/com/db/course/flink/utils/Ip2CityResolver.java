package com.db.course.flink.utils;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;

/**
 * Resolves IP address to city name using an embedded CSV mapping.
 * Loads ip_city_map.csv from the classpath and performs longest-prefix matching.
 */
public class Ip2CityResolver {

    private static final List<Entry> ENTRIES = new ArrayList<>();

    static {
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(
                        Ip2CityResolver.class.getClassLoader()
                                .getResourceAsStream("ip_city_map.csv")))) {

            String line;
            boolean header = true;
            while ((line = reader.readLine()) != null) {
                if (header) {
                    header = false;
                    continue;
                }
                String[] parts = line.split(",", 2);
                if (parts.length >= 2) {
                    String prefix = parts[0].trim();
                    String city = parts[1].trim();
                    if (!prefix.isEmpty() && !city.isEmpty()) {
                        ENTRIES.add(new Entry(prefix, city));
                    }
                }
            }
        } catch (Exception e) {
            // If the resource is not available, resolve() will return "unknown"
        }

        // Sort by prefix length descending for longest-prefix match
        ENTRIES.sort((a, b) -> Integer.compare(b.prefix.length(), a.prefix.length()));
    }

    /**
     * Resolve an IP address to a city name.
     *
     * @param ip the IP address (dotted-decimal or prefix)
     * @return city name, or "unknown" if no match found
     */
    public static String resolve(String ip) {
        if (ip == null || ip.isEmpty()) {
            return "unknown";
        }
        for (Entry entry : ENTRIES) {
            if (ip.startsWith(entry.prefix)) {
                return entry.city;
            }
        }
        return "unknown";
    }

    private static class Entry {
        final String prefix;
        final String city;

        Entry(String prefix, String city) {
            this.prefix = prefix;
            this.city = city;
        }
    }
}
