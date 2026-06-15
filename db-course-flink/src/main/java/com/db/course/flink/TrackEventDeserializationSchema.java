package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.connectors.kafka.KafkaDeserializationSchema;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;

/**
 * Flink 1.12 Kafka deserializer for TrackEvent JSON messages.
 * Malformed records are silently skipped.
 */
public class TrackEventDeserializationSchema implements KafkaDeserializationSchema<TrackEvent> {

    private static final long serialVersionUID = 1L;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public boolean isEndOfStream(TrackEvent nextElement) {
        return false;
    }

    @Override
    public TrackEvent deserialize(ConsumerRecord<byte[], byte[]> record) throws IOException {
        if (record.value() == null || record.value().length == 0) {
            return null;
        }
        try {
            return MAPPER.readValue(record.value(), TrackEvent.class);
        } catch (Exception e) {
            return null; // skip malformed
        }
    }

    @Override
    public TypeInformation<TrackEvent> getProducedType() {
        return TypeInformation.of(TrackEvent.class);
    }
}
