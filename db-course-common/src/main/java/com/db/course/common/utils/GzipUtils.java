package com.db.course.common.utils;

import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Utility class for Gzip compression and decompression.
 * Used for compressing large crowd export payloads stored in Redis.
 */
@Slf4j
public final class GzipUtils {

    private static final int BUFFER_SIZE = 8192;

    private GzipUtils() {
        // utility class
    }

    /**
     * Compress a string to a Gzip-compressed byte array.
     *
     * @param input the string to compress
     * @return Gzip-compressed bytes, or null if compression fails
     */
    public static byte[] compress(String input) {
        if (input == null || input.isEmpty()) {
            return new byte[0];
        }

        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             GZIPOutputStream gzip = new GZIPOutputStream(bos)) {
            gzip.write(input.getBytes(StandardCharsets.UTF_8));
            gzip.finish();
            return bos.toByteArray();
        } catch (IOException e) {
            log.error("Failed to compress string: {}", e.getMessage(), e);
            return null;
        }
    }

    /**
     * Decompress a Gzip-compressed byte array back to a string.
     *
     * @param compressed the Gzip-compressed bytes
     * @return decompressed string, or null if decompression fails
     */
    public static String decompress(byte[] compressed) {
        if (compressed == null || compressed.length == 0) {
            return "";
        }

        try (ByteArrayInputStream bis = new ByteArrayInputStream(compressed);
             GZIPInputStream gis = new GZIPInputStream(bis);
             ByteArrayOutputStream bos = new ByteArrayOutputStream()) {

            byte[] buffer = new byte[BUFFER_SIZE];
            int len;
            while ((len = gis.read(buffer)) != -1) {
                bos.write(buffer, 0, len);
            }

            return bos.toString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            log.error("Failed to decompress bytes: {}", e.getMessage(), e);
            return null;
        }
    }
}
