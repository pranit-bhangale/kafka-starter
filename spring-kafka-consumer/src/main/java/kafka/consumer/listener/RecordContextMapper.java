package kafka.consumer.listener;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import kafka.core.model.MessageContext;
import kafka.core.model.StarterHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/**
 * Internal helper converting raw Kafka {@link ConsumerRecord} instances into {@link MessageContext}.
 */
final class RecordContextMapper {

    private RecordContextMapper() {
    }

    static <K, V> MessageContext<K, V> toContext(ConsumerRecord<K, V> record) {
        Map<String, String> headers = new LinkedHashMap<>();
        for (Header header : record.headers()) {
            if (header.key() != null && header.value() != null) {
                headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
            }
        }
        String correlationId = headers.get(StarterHeaders.CORRELATION_ID);
        Instant timestamp = record.timestamp() > 0
                ? Instant.ofEpochMilli(record.timestamp())
                : Instant.now();
        return MessageContext.<K, V>builder()
                .topic(record.topic())
                .partition(record.partition())
                .offset(record.offset())
                .timestamp(timestamp)
                .key(record.key())
                .payload(record.value())
                .headers(headers)
                .correlationId(correlationId)
                .rawRecord(record)
                .build();
    }
}
