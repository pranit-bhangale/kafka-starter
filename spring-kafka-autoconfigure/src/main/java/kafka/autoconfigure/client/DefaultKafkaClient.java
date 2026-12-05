package kafka.autoconfigure.client;

import kafka.consumer.listener.KafkaMessageConsumer;
import kafka.core.client.ConsumerSubscription;
import kafka.core.client.KafkaClient;
import kafka.core.model.BatchMessageContext;
import kafka.core.model.MessageContext;
import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import kafka.producer.MessageProducer;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Default {@link KafkaClient} unifying synchronous and asynchronous producer and consumer
 * operations behind one zero-boilerplate facade.
 */
@SuppressWarnings({"unchecked"})
public class DefaultKafkaClient implements KafkaClient {

    private final ObjectProvider<MessageProducer<Object, Object>> producerProvider;
    private final ObjectProvider<KafkaMessageConsumer<Object, Object>> consumerProvider;

    public DefaultKafkaClient(
            ObjectProvider<MessageProducer<Object, Object>> producerProvider,
            ObjectProvider<KafkaMessageConsumer<Object, Object>> consumerProvider
    ) {
        this.producerProvider = producerProvider;
        this.consumerProvider = consumerProvider;
    }

    @Override
    public <K, V> PublishResult<K, V> produce(MessageEnvelope<K, V> envelope, Duration timeout) {
        return this.<K, V>requireProducer().send(envelope, timeout);
    }

    @Override
    public <K, V> CompletableFuture<List<PublishResult<K, V>>> produceBatchAsync(List<MessageEnvelope<K, V>> envelopes) {
        return this.<K, V>requireProducer().sendBatchAsync(envelopes);
    }

    @Override
    public <K, V> PublishResult<K, V> produce(String topic, @Nullable V payload) {
        return this.<K, V>requireProducer().produce(topic, payload);
    }

    @Override
    public <K, V> PublishResult<K, V> produce(String topic, @Nullable K key, @Nullable V payload) {
        return this.<K, V>requireProducer().produce(topic, key, payload);
    }

    @Override
    public <K, V> PublishResult<K, V> produce(String topic, int partition, @Nullable K key, @Nullable V payload) {
        return this.<K, V>requireProducer().produce(topic, partition, key, payload);
    }

    @Override
    public <K, V> PublishResult<K, V> produce(MessageEnvelope<K, V> envelope) {
        return this.<K, V>requireProducer().send(envelope);
    }

    @Override
    public <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(String topic, @Nullable V payload) {
        return this.<K, V>requireProducer().produceAsync(topic, payload);
    }

    @Override
    public <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(
            String topic, @Nullable K key, @Nullable V payload
    ) {
        return this.<K, V>requireProducer().produceAsync(topic, key, payload);
    }

    @Override
    public <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(
            String topic, int partition, @Nullable K key, @Nullable V payload
    ) {
        return this.<K, V>requireProducer().produceAsync(topic, partition, key, payload);
    }

    @Override
    public <K, V> CompletableFuture<PublishResult<K, V>> produceAsync(MessageEnvelope<K, V> envelope) {
        return this.<K, V>requireProducer().sendAsync(envelope);
    }

    @Override
    public <K, V> ConsumerSubscription consume(String topic, Consumer<MessageContext<K, V>> handler) {
        return this.<K, V>requireConsumer().consume(topic, null, null, null, null, handler);
    }

    @Override
    public <K, V> ConsumerSubscription consume(String topic, int partition, Consumer<MessageContext<K, V>> handler) {
        return this.<K, V>requireConsumer().consume(topic, partition, null, null, null, handler);
    }

    @Override
    public <K, V> ConsumerSubscription consume(String topic, String groupId, Consumer<MessageContext<K, V>> handler) {
        return this.<K, V>requireConsumer().consume(topic, null, groupId, null, null, handler);
    }

    @Override
    public <K, V> ConsumerSubscription consume(
            String topic, @Nullable Integer partition,
            @Nullable String groupId, @Nullable Class<V> payloadType,
            Consumer<MessageContext<K, V>> handler
    ) {
        return this.<K, V>requireConsumer().consume(topic, partition, groupId, null, payloadType, handler);
    }

    @Override
    public <K, V> ConsumerSubscription consumeAsync(
            String topic, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler
    ) {
        return this.<K, V>requireConsumer().consumeAsync(topic, null, null, null, null, asyncHandler);
    }

    @Override
    public <K, V> ConsumerSubscription consumeAsync(
            String topic, int partition, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler
    ) {
        return this.<K, V>requireConsumer().consumeAsync(topic, partition, null, null, null, asyncHandler);
    }

    @Override
    public <K, V> ConsumerSubscription consumeAsync(
            String topic, String groupId, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler
    ) {
        return this.<K, V>requireConsumer().consumeAsync(topic, null, groupId, null, null, asyncHandler);
    }

    @Override
    public <K, V> ConsumerSubscription consumeAsync(
            String topic, @Nullable Integer partition,
            @Nullable String groupId, @Nullable Class<V> payloadType,
            Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler
    ) {
        return this.<K, V>requireConsumer().consumeAsync(topic, partition, groupId, null, payloadType, asyncHandler);
    }

    @Override
    public <K, V> ConsumerSubscription consumeBatch(
            String topic, @Nullable String groupId,
            @Nullable Class<V> payloadType,
            Consumer<BatchMessageContext<K, V>> batchHandler
    ) {
        return this.<K, V>requireConsumer().consumeBatch(topic, groupId, null, payloadType, batchHandler);
    }

    @Override
    public <K, V> ConsumerSubscription consumeBatchAsync(
            String topic, @Nullable String groupId, @Nullable Class<V> payloadType,
            Function<BatchMessageContext<K, V>, CompletableFuture<Void>> asyncBatchHandler
    ) {
        return this.<K, V>requireConsumer().consumeBatchAsync(topic, groupId, null, payloadType, asyncBatchHandler);
    }

    @Override
    public <K, V> Optional<MessageContext<K, V>> pollOnce(String topic, Duration timeout) {
        return this.<K, V>requireConsumer().pollOnce(topic, null, null, timeout);
    }

    @Override
    public <K, V> Optional<MessageContext<K, V>> pollOnce(
            String topic, @Nullable String groupId,
            @Nullable Class<V> payloadType, Duration timeout
    ) {
        return this.<K, V>requireConsumer().pollOnce(topic, groupId, payloadType, timeout);
    }

    @Override
    public <K, V> CompletableFuture<Optional<MessageContext<K, V>>> pollOnceAsync(String topic, Duration timeout) {
        return this.<K, V>requireConsumer().pollOnceAsync(topic, null, null, timeout);
    }

    @Override
    public <K, V> CompletableFuture<Optional<MessageContext<K, V>>> pollOnceAsync(
            String topic, @Nullable String groupId,
            @Nullable Class<V> payloadType, Duration timeout
    ) {
        return this.<K, V>requireConsumer().pollOnceAsync(topic, groupId, payloadType, timeout);
    }

    private <K, V> KafkaMessageConsumer<K, V> requireConsumer() {
        KafkaMessageConsumer<Object, Object> consumer = consumerProvider.getIfAvailable();
        if (consumer == null) {
            throw new IllegalStateException("Kafka consumer is disabled. Set kafka.starter.consumer.enabled=true (or omit it).");
        }
        return (KafkaMessageConsumer<K, V>) consumer;
    }

    private <K, V> MessageProducer<K, V> requireProducer() {
        MessageProducer<Object, Object> producer = producerProvider.getIfAvailable();
        if (producer == null) {
            throw new IllegalStateException("Kafka producer is disabled. Set kafka.starter.producer.enabled=true (or omit it).");
        }
        return (MessageProducer<K, V>) producer;
    }
}
