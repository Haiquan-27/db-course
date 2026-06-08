package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;

/**
 * Deserializes Kafka JSON messages into TrackEvent POJOs.
 * Malformed records are silently skipped (return null).
 */
public class TrackEventDeserializationSchema implements KafkaRecordDeserializationSchema<TrackEvent> {

    private static final long serialVersionUID = 1L;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record,
                            Collector<TrackEvent> out) throws IOException {
        if (record.value() == null || record.value().length == 0) {
            return;
        }
        try {
            TrackEvent event = MAPPER.readValue(record.value(), TrackEvent.class);
            out.collect(event);
        } catch (Exception e) {
            // Malformed JSON — skip silently
        }
    }

    @Override
    public TypeInformation<TrackEvent> getProducedType() {
        return TypeInformation.of(TrackEvent.class);
    }
}
