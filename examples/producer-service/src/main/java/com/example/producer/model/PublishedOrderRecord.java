package com.example.producer.model;

import java.time.Instant;

/**
 * Record stored in the producer's in-memory collection after publishing to Kafka.
 */
public record PublishedOrderRecord(
        String topic,
        int partition,
        long offset,
        String correlationId,
        Instant publishedAt,
        String mode,
        OrderEvent event
) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String topic;
        private int partition;
        private long offset;
        private String correlationId;
        private Instant publishedAt = Instant.now();
        private String mode;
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

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder publishedAt(Instant publishedAt) {
            this.publishedAt = publishedAt;
            return this;
        }

        public Builder mode(String mode) {
            this.mode = mode;
            return this;
        }

        public Builder event(OrderEvent event) {
            this.event = event;
            return this;
        }

        public PublishedOrderRecord build() {
            return new PublishedOrderRecord(topic, partition, offset, correlationId, publishedAt, mode, event);
        }
    }
}
