package com.db.course.common;

import com.db.course.common.utils.GzipUtils;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for GzipUtils compression and decompression.
 */
class GzipUtilsTest {

    @Test
    void compressThenDecompress_shouldReturnOriginalString() {
        String original = "Hello, DB Course! This is a test string for Gzip compression.";

        byte[] compressed = GzipUtils.compress(original);
        assertThat(compressed).isNotNull();
        assertThat(compressed.length).isGreaterThan(0);

        String decompressed = GzipUtils.decompress(compressed);
        assertThat(decompressed).isNotNull();
        assertThat(decompressed).isEqualTo(original);
    }

    @Test
    void compressThenDecompress_longText_shouldPreserveContent() {
        StringBuilder sb = new StringBuilder(10_000);
        for (int i = 0; i < 10_000; i++) sb.append('A');
        String original = sb.toString();

        byte[] compressed = GzipUtils.compress(original);
        assertThat(compressed).isNotNull();
        // Compressed size should be smaller than original for repetitive data
        assertThat(compressed.length).isLessThan(original.length());

        String decompressed = GzipUtils.decompress(compressed);
        assertThat(decompressed).isEqualTo(original);
    }

    @Test
    void compressThenDecompress_chineseText_shouldPreserveContent() {
        String original = "你好世界！这是一个测试字符串，包含中文、英文和数字 123。";

        byte[] compressed = GzipUtils.compress(original);
        assertThat(compressed).isNotNull();

        String decompressed = GzipUtils.decompress(compressed);
        assertThat(decompressed).isEqualTo(original);
    }

    @Test
    void compressThenDecompress_jsonString_shouldPreserveContent() {
        String original = "{\"name\":\"张三\",\"age\":28,\"city\":\"北京\",\"tags\":[\"dinner\",\"spicy\",\"hotpot\"]}";

        byte[] compressed = GzipUtils.compress(original);
        String decompressed = GzipUtils.decompress(compressed);

        assertThat(decompressed).isEqualTo(original);
    }

    @Test
    void compress_emptyString_shouldReturnEmptyByteArray() {
        byte[] compressed = GzipUtils.compress("");
        assertThat(compressed).isNotNull();
        assertThat(compressed.length).isEqualTo(0);
    }

    @Test
    void compress_null_shouldReturnEmptyByteArray() {
        byte[] compressed = GzipUtils.compress(null);
        assertThat(compressed).isNotNull();
        assertThat(compressed.length).isEqualTo(0);
    }

    @Test
    void decompress_emptyArray_shouldReturnEmptyString() {
        String result = GzipUtils.decompress(new byte[0]);
        assertThat(result).isEqualTo("");
    }

    @Test
    void decompress_null_shouldReturnEmptyString() {
        String result = GzipUtils.decompress(null);
        assertThat(result).isEqualTo("");
    }

    @Test
    void decompress_invalidData_shouldReturnNull() {
        byte[] invalidData = "this is not gzip data".getBytes(StandardCharsets.UTF_8);
        String result = GzipUtils.decompress(invalidData);
        assertThat(result).isNull();
    }

    @Test
    void compressedSize_shouldBeSmallerForRepetitiveData() {
        String original = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        byte[] compressed = GzipUtils.compress(original);
        assertThat(compressed).isNotNull();
        assertThat(compressed.length).isLessThan(original.length());
    }

    @Test
    void roundTrip_shouldPreserveLargeDataset() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 1000; i++) {
            sb.append("User_").append(i).append(",");
        }
        String original = sb.toString();

        byte[] compressed = GzipUtils.compress(original);
        String decompressed = GzipUtils.decompress(compressed);

        assertThat(decompressed).isEqualTo(original);
        assertThat(compressed.length).isLessThan(original.getBytes(StandardCharsets.UTF_8).length);
    }
}
