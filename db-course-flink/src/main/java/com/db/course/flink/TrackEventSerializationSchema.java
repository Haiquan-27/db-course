package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.api.common.serialization.SerializationSchema;

/**
 * Serializes TrackEvent to JSON bytes for Kafka track-clean topic.
 */
public class TrackEventSerializationSchema implements SerializationSchema<TrackEvent> {

    private static final long serialVersionUID = 1L;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    @Override
    public byte[] serialize(TrackEvent event) {
        try {
            return MAPPER.writeValueAsBytes(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize TrackEvent", e);
        }
    }
}
