package com.example.consumer.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import kafka.core.model.MessageContext;

/**
 * Stored representation of a consumed Kafka order record, including metadata for API inspection.
 */
public record ConsumedOrderRecord(
        String topic,
        int partition,
        long offset,
        String key,
        String correlationId,
        Instant kafkaTimestamp,
        Instant consumedAt,
        String workerThread,
        Map<String, String> headers,
        OrderEvent event
) {

    public ConsumedOrderRecord {
        headers = headers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    public static ConsumedOrderRecord from(MessageContext<String, OrderEvent> context) {
        return builder()
                .topic(context.topic())
                .partition(context.partition())
                .offset(context.offset())
                .key(context.key())
                .correlationId(context.correlationId())
                .kafkaTimestamp(context.timestamp())
                .workerThread(Thread.currentThread().toString())
                .headers(context.headers())
                .event(context.payload())
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String topic;
        private int partition;
        private long offset;
        private String key;
        private String correlationId;
        private Instant kafkaTimestamp;
        private Instant consumedAt = Instant.now();
        private String workerThread;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private OrderEvent event;

        private Builder() {
        }

        public Builder topic(String topic) {
            this.topic = topic;
            return this;
        }

        public Builder partition(int partition) {
            this.partition = partition;
            return this;
        }

        public Builder offset(long offset) {
            this.offset = offset;
            return this;
        }

        public Builder key(String key) {
            this.key = key;
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder kafkaTimestamp(Instant kafkaTimestamp) {
            this.kafkaTimestamp = kafkaTimestamp;
            return this;
        }

        public Builder consumedAt(Instant consumedAt) {
            this.consumedAt = consumedAt;
            return this;
        }

        public Builder workerThread(String workerThread) {
            this.workerThread = workerThread;
            return this;
        }

        public Builder headers(Map<String, String> headers) {
            if (headers != null) {
                this.headers.putAll(headers);
            }
            return this;
        }

        public Builder event(OrderEvent event) {
            this.event = event;
            return this;
        }

        public ConsumedOrderRecord build() {
            return new ConsumedOrderRecord(
                    topic,
                    partition,
                    offset,
                    key,
                    correlationId,
                    kafkaTimestamp,
                    consumedAt,
                    workerThread,
                    headers,
                    event
            );
        }
    }
}
