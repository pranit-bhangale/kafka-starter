package kafka.core.model;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Rich inbound message context passed to consumer handlers.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public record MessageContext<K, V>(
        String topic,
        int partition,
        long offset,
        Instant timestamp,
        @Nullable K key,
        @Nullable V payload,
        Map<String, String> headers,
        @Nullable String correlationId,
        ConsumerRecord<K, V> rawRecord
) {

    public MessageContext {
        headers = headers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    public static <K, V> Builder<K, V> builder() {
        return new Builder<>();
    }

    public @Nullable String header(String name) {
        return headers.get(name);
    }

    public static final class Builder<K, V> {
        private final Map<String, String> headers = new LinkedHashMap<>();
        private String topic;
        private int partition;
        private long offset;
        private Instant timestamp = Instant.now();
        private @Nullable K key;
        private @Nullable V payload;
        private @Nullable String correlationId;
        private ConsumerRecord<K, V> rawRecord;

        private Builder() {
        }

        public Builder<K, V> topic(String topic) {
            this.topic = topic;
            return this;
        }

        public Builder<K, V> partition(int partition) {
            this.partition = partition;
            return this;
        }

        public Builder<K, V> offset(long offset) {
            this.offset = offset;
            return this;
        }

        public Builder<K, V> timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder<K, V> key(@Nullable K key) {
            this.key = key;
            return this;
        }

        public Builder<K, V> payload(@Nullable V payload) {
            this.payload = payload;
            return this;
        }

        public Builder<K, V> header(String name, String value) {
            if (name != null && value != null) this.headers.put(name, value);
            return this;
        }

        public Builder<K, V> headers(@Nullable Map<String, String> headers) {
            if (headers != null) this.headers.putAll(headers);
            return this;
        }

        public Builder<K, V> correlationId(@Nullable String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder<K, V> rawRecord(ConsumerRecord<K, V> rawRecord) {
            this.rawRecord = rawRecord;
            return this;
        }

        public MessageContext<K, V> build() {
            return new MessageContext<>(
                    topic, partition, offset,
                    timestamp, key, payload,
                    headers, correlationId, rawRecord
            );
        }
    }
}
