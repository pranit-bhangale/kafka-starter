package kafka.core.client;

import kafka.core.model.BatchMessageContext;
import kafka.core.model.MessageContext;
import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

public interface KafkaClient {

    <K, V> PublishResult<K, V> produce(MessageEnvelope<K, V> envelope, Duration timeout);

    <K, V> CompletableFuture<List<PublishResult<K, V>>> produceBatchAsync(List<MessageEnvelope<K, V>> envelopes);

    default <K, V> PublishResult<K, V> send(String topic, @Nullable V payload) {
        return produce(topic, payload);
    }

    <K, V> PublishResult<K, V> produce(String topic, @Nullable V payload);

    default <K, V> PublishResult<K, V> send(String topic, @Nullable K key, @Nullable V payload) {
        return produce(topic, key, payload);
    }

    <K, V> PublishResult<K, V> produce(String topic, @Nullable K key, @Nullable V payload);

    default <K, V> PublishResult<K, V> send(String topic, int partition, @Nullable K key, @Nullable V payload) {
        return produce(topic, partition, key, payload);
    }

    <K, V> PublishResult<K, V> produce(String topic, int partition, @Nullable K key, @Nullable V payload);

    default <K, V> PublishResult<K, V> send(MessageEnvelope<K, V> envelope) {
        return produce(envelope);
    }

    <K, V> PublishResult<K, V> produce(MessageEnvelope<K, V> envelope);

    default <K, V> CompletableFuture<PublishResult<K, V>> sendAsync(String topic, @Nullable V payload) {
        return produceAsync(topic, payload);
    }

    <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(String topic, @Nullable V payload);

    default <K, V> CompletableFuture<PublishResult<K, V>> sendAsync(String topic, @Nullable K key, @Nullable V payload) {
        return produceAsync(topic, key, payload);
    }

    <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(String topic, @Nullable K key, @Nullable V payload);

    default <K, V> CompletableFuture<PublishResult<K, V>> sendAsync(String topic, int partition, @Nullable K key, @Nullable V payload) {
        return produceAsync(topic, partition, key, payload);
    }

    <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(String topic, int partition, @Nullable K key, @Nullable V payload);

    default <K, V> CompletableFuture<PublishResult<K, V>> sendAsync(MessageEnvelope<K, V> envelope) {
        return produceAsync(envelope);
    }

    <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(MessageEnvelope<K, V> envelope);

    <K, V> ConsumerSubscription consume(String topic, Consumer<MessageContext<K, V>> handler);

    <K, V> ConsumerSubscription consume(String topic, int partition, Consumer<MessageContext<K, V>> handler);

    <K, V> ConsumerSubscription consume(String topic, String groupId, Consumer<MessageContext<K, V>> handler);

    <K, V> ConsumerSubscription consume(String topic, @Nullable Integer partition, @Nullable String groupId, @Nullable Class<V> payloadType, Consumer<MessageContext<K, V>> handler);

    <K, V> ConsumerSubscription consumeAsync(String topic, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler);

    <K, V> ConsumerSubscription consumeAsync(String topic, int partition, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler);

    <K, V> ConsumerSubscription consumeAsync(String topic, String groupId, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler);

    <K, V> ConsumerSubscription consumeAsync(String topic, @Nullable Integer partition, @Nullable String groupId, @Nullable Class<V> payloadType, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler);

    <K, V> ConsumerSubscription consumeBatch(String topic, @Nullable String groupId, @Nullable Class<V> payloadType, Consumer<BatchMessageContext<K, V>> batchHandler);

    <K, V> ConsumerSubscription consumeBatchAsync(String topic, @Nullable String groupId, @Nullable Class<V> payloadType, Function<BatchMessageContext<K, V>, CompletableFuture<Void>> asyncBatchHandler);

    <K, V> Optional<MessageContext<K, V>> pollOnce(String topic, Duration timeout);

    <K, V> Optional<MessageContext<K, V>> pollOnce(String topic, @Nullable String groupId, @Nullable Class<V> payloadType, Duration timeout);

    <K, V> CompletableFuture<Optional<MessageContext<K, V>>> pollOnceAsync(String topic, Duration timeout);

    <K, V> CompletableFuture<Optional<MessageContext<K, V>>> pollOnceAsync(String topic, @Nullable String groupId, @Nullable Class<V> payloadType, Duration timeout);
}
