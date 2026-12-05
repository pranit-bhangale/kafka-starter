package kafka.producer;

import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Generic Kafka producer SPI supporting synchronous and asynchronous ({@link CompletableFuture}) publishing.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public interface MessageProducer<K, V> {

    PublishResult<K, V> send(MessageEnvelope<K, V> envelope, Duration timeout);

    CompletableFuture<List<PublishResult<K, V>>> sendBatchAsync(List<MessageEnvelope<K, V>> envelopes);

    default PublishResult<K, V> produce(String topic, @Nullable V payload) {
        return send(MessageEnvelope.of(topic, payload));
    }

    PublishResult<K, V> send(MessageEnvelope<K, V> envelope);

    default PublishResult<K, V> produce(String topic, @Nullable K key, @Nullable V payload) {
        return send(MessageEnvelope.of(topic, key, payload));
    }

    default PublishResult<K, V> produce(String topic, int partition, @Nullable K key, @Nullable V payload) {
        return send(MessageEnvelope.of(topic, partition, key, payload));
    }

    default CompletableFuture<PublishResult<K, V>> produceAsync(String topic, @Nullable V payload) {
        return sendAsync(MessageEnvelope.of(topic, payload));
    }

    CompletableFuture<PublishResult<K, V>> sendAsync(MessageEnvelope<K, V> envelope);

    default CompletableFuture<PublishResult<K, V>> produceAsync(String topic, @Nullable K key, @Nullable V payload) {
        return sendAsync(MessageEnvelope.of(topic, key, payload));
    }

    default CompletableFuture<PublishResult<K, V>> produceAsync(
            String topic,
            int partition,
            @Nullable K key,
            @Nullable V payload
    ) {
        return sendAsync(MessageEnvelope.of(topic, partition, key, payload));
    }
}
