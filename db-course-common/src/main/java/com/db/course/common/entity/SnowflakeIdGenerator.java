package com.db.course.common.entity;

/**
 * Twitter-style Snowflake ID generator.
 * <p>
 * ID structure (63 bits total):
 * <pre>
 *   41 bits timestamp (millisecond epoch)
 *   10 bits worker ID
 *   12 bits sequence number
 * </pre>
 * The combined 63-bit value is encoded as a hex string for string-based IDs.
 */
public class SnowflakeIdGenerator {

    private static final long EPOCH = 1700000000000L;

    private static final long WORKER_ID_BITS = 10L;
    private static final long SEQUENCE_BITS = 12L;

    private static final long WORKER_ID_SHIFT = SEQUENCE_BITS;
    private static final long TIMESTAMP_SHIFT = SEQUENCE_BITS + WORKER_ID_BITS;

    private static final long SEQUENCE_MASK = ~(-1L << SEQUENCE_BITS);

    private final long workerId;
    private long lastTimestamp = -1L;
    private long sequence = 0L;

    public SnowflakeIdGenerator(long workerId) {
        long maxWorkerId = ~(-1L << WORKER_ID_BITS);
        if (workerId < 0 || workerId > maxWorkerId) {
            throw new IllegalArgumentException(
                    "Worker ID must be between 0 and " + maxWorkerId);
        }
        this.workerId = workerId;
    }

    /**
     * Generate the next ID as a 64-bit long.
     */
    public synchronized long nextId() {
        long timestamp = System.currentTimeMillis();

        if (timestamp < lastTimestamp) {
            long diff = lastTimestamp - timestamp;
            if (diff > 5000) {
                throw new IllegalStateException(
                        "Clock moved backwards by " + diff + " ms");
            }
            // Small clock drift: wait until caught up
            timestamp = tilNextMillis(lastTimestamp);
        }

        if (timestamp == lastTimestamp) {
            sequence = (sequence + 1) & SEQUENCE_MASK;
            if (sequence == 0) {
                timestamp = tilNextMillis(lastTimestamp);
            }
        } else {
            sequence = 0L;
        }

        lastTimestamp = timestamp;

        return ((timestamp - EPOCH) << TIMESTAMP_SHIFT)
                | (workerId << WORKER_ID_SHIFT)
                | sequence;
    }

    /**
     * Generate the next ID as an uppercase hex string (no prefix).
     */
    public String nextIdStr() {
        return Long.toHexString(nextId()).toUpperCase();
    }

    /**
     * Generate the next ID as a prefixed hex string.
     * <p>
     * Example: {@code nextIdStr("d_")} returns {@code "d_A3F2B9C01D04"}.
     *
     * @param prefix the prefix to prepend (e.g. "d_", "u_", "e_")
     * @return prefixed hex ID string
     */
    public String nextIdStr(String prefix) {
        return prefix + nextIdStr();
    }

    private long tilNextMillis(long lastTimestamp) {
        long timestamp = System.currentTimeMillis();
        while (timestamp <= lastTimestamp) {
            timestamp = System.currentTimeMillis();
        }
        return timestamp;
    }

    /**
     * Get the worker ID assigned to this generator.
     */
    public long getWorkerId() {
        return workerId;
    }
}
