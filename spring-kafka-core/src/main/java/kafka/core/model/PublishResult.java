package kafka.core.model;

import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * Result metadata returned after publishing a message to Kafka.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public record PublishResult<K, V>(
        String topic,
        int partition,
        long offset,
        Instant timestamp,
        @Nullable K key,
        @Nullable V payload,
        @Nullable String correlationId
) {

    public static <K, V> Builder<K, V> builder() {
        return new Builder<>();
    }

    public static final class Builder<K, V> {
        private String topic;
        private int partition;
        private long offset;
        private Instant timestamp = Instant.now();
        private @Nullable K key;
        private @Nullable V payload;
        private @Nullable String correlationId;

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

        public Builder<K, V> correlationId(@Nullable String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public PublishResult<K, V> build() {
            return new PublishResult<>(topic, partition, offset, timestamp, key, payload, correlationId);
        }
    }
}
