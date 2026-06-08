package com.db.course.common;

import com.db.course.common.entity.SnowflakeIdGenerator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for SnowflakeIdGenerator.
 * Verifies uniqueness, prefix behavior, and monotonic ordering.
 */
class SnowflakeIdGeneratorTest {

    private SnowflakeIdGenerator generator;

    @BeforeEach
    void setUp() {
        generator = new SnowflakeIdGenerator(1);
    }

    @Test
    void generate100kUniqueIds_shouldAllBeDistinct() {
        int count = 100_000;
        Set<Long> ids = new HashSet<>(count);

        for (int i = 0; i < count; i++) {
            ids.add(generator.nextId());
        }

        assertThat(ids)
                .as("Generated %d IDs should all be unique", count)
                .hasSize(count);
    }

    @Test
    void prefixedIds_shouldStartWithCorrectPrefix() {
        String prefix1 = "d_";
        String prefix2 = "u_";
        String prefix3 = "e_";

        String deviceId = generator.nextIdStr(prefix1);
        String userId = generator.nextIdStr(prefix2);
        String eventId = generator.nextIdStr(prefix3);

        assertThat(deviceId).startsWith("d_");
        assertThat(userId).startsWith("u_");
        assertThat(eventId).startsWith("e_");
    }

    @Test
    void ids_shouldBeMonotonicallyIncreasing() {
        int count = 10_000;
        long[] ids = new long[count];

        for (int i = 0; i < count; i++) {
            ids[i] = generator.nextId();
        }

        for (int i = 1; i < count; i++) {
            assertThat(ids[i])
                    .as("ID at index %d should be greater than index %d", i, i - 1)
                    .isGreaterThan(ids[i - 1]);
        }
    }

    @Test
    void nextIdStr_withoutPrefix_shouldReturnHexString() {
        String id = generator.nextIdStr();
        assertThat(id).isNotNull();
        assertThat(id).matches("[0-9A-F]+");
    }

    @Test
    void nextIdStr_withPrefix_shouldReturnPrefixedHexString() {
        String id = generator.nextIdStr("d_");
        assertThat(id).startsWith("d_");
        String hexPart = id.substring(2);
        assertThat(hexPart).matches("[0-9A-F]+");
    }

    @Test
    void workerId_shouldMatchConstructorArg() {
        assertThat(generator.getWorkerId()).isEqualTo(1L);
    }

    @Test
    void constructor_withInvalidWorkerId_shouldThrow() {
        assertThatThrownBy(() -> new SnowflakeIdGenerator(-1))
                .isInstanceOf(IllegalArgumentException.class);

        // Max worker ID for 10 bits is 1023
        assertThatThrownBy(() -> new SnowflakeIdGenerator(1024))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void consecutiveIds_shouldBeUniqueInMultiThreadedAccess() {
        int count = 10_000;
        Set<Long> ids = ConcurrentHashMap.newKeySet(count);

        LongStream.range(0, count).parallel().forEach(i -> {
            ids.add(generator.nextId());
        });

        assertThat(ids)
                .as("Concurrent ID generation should produce unique IDs")
                .hasSize(count);
    }
}
