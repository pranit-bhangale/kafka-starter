package kafka.core.model;

import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Generic outbound message envelope sent through the starter producer APIs.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public record MessageEnvelope<K, V>(
        String topic,
        @Nullable Integer partition,
        @Nullable K key,
        @Nullable V payload,
        Map<String, String> headers,
        @Nullable String correlationId,
        Instant timestamp
) {

    public MessageEnvelope {
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("Topic must not be blank");
        headers = headers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        if (timestamp == null) timestamp = Instant.now();
    }

    public static <K, V> MessageEnvelope<K, V> of(String topic, @Nullable V payload) {
        return MessageEnvelope.<K, V>builder(topic).payload(payload).build();
    }

    public static <K, V> Builder<K, V> builder(String topic) {
        return new Builder<>(topic);
    }

    public static <K, V> MessageEnvelope<K, V> of(String topic, @Nullable K key, @Nullable V payload) {
        return MessageEnvelope.<K, V>builder(topic).key(key).payload(payload).build();
    }

    public static <K, V> MessageEnvelope<K, V> of(
            String topic, @Nullable Integer partition,
            @Nullable K key, @Nullable V payload
    ) {
        return MessageEnvelope.<K, V>builder(topic).partition(partition).key(key).payload(payload).build();
    }

    public MessageEnvelope<K, V> withCorrelationId(String correlationId) {
        return toBuilder().correlationId(correlationId).build();
    }

    public Builder<K, V> toBuilder() {
        return new Builder<K, V>(topic)
                .partition(partition)
                .key(key)
                .payload(payload)
                .headers(headers)
                .correlationId(correlationId)
                .timestamp(timestamp);
    }

    public MessageEnvelope<K, V> withHeaders(Map<String, String> enrichedHeaders) {
        return new Builder<K, V>(topic)
                .partition(partition)
                .key(key)
                .payload(payload)
                .headers(enrichedHeaders)
                .correlationId(correlationId)
                .timestamp(timestamp)
                .build();
    }

    public static final class Builder<K, V> {
        private final String topic;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private @Nullable Integer partition;
        private @Nullable K key;
        private @Nullable V payload;
        private @Nullable String correlationId;
        private @Nullable Instant timestamp;

        private Builder(String topic) {
            this.topic = topic;
        }

        public Builder<K, V> partition(@Nullable Integer partition) {
            this.partition = partition;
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

        public Builder<K, V> headers(Map<String, String> headers) {
            if (headers != null) this.headers.putAll(headers);
            return this;
        }

        public Builder<K, V> correlationId(@Nullable String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder<K, V> timestamp(@Nullable Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public MessageEnvelope<K, V> build() {
            return new MessageEnvelope<>(topic, partition, key, payload, headers, correlationId, timestamp);
        }
    }
}
