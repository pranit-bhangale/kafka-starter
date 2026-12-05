package kafka.consumer.listener;

import io.micrometer.observation.ObservationRegistry;
import kafka.consumer.interceptor.ConsumerInterceptorChain;
import kafka.core.client.ConsumerSubscription;
import kafka.core.exception.KafkaConsumeException;
import kafka.core.model.BatchMessageContext;
import kafka.core.model.MessageContext;
import kafka.core.model.SerializationFormat;
import kafka.core.model.TopicDefinition;
import kafka.core.serialization.DeserializerFactory;
import kafka.core.topic.TopicCatalog;
import kafka.core.topic.TopicNameResolver;
import kafka.core.topic.TopicProvisioner;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.Deserializer;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.BatchMessageListener;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.TopicPartitionOffset;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Default {@link KafkaMessageConsumer} managing virtual-thread-enabled listener containers,
 * async handler pipelines, and one-shot polling subscriptions.
 */
public class DefaultMessageConsumer<K, V> implements KafkaMessageConsumer<K, V>, DisposableBean {

    private static final Duration DEFAULT_ASYNC_HANDLER_TIMEOUT = Duration.ofSeconds(60);

    private final ConsumerFactory<K, V> consumerFactory;
    private final TopicCatalog topicCatalog;
    private final TopicNameResolver topicNameResolver;
    private final DeserializerFactory deserializerFactory;
    private final CommonErrorHandler commonErrorHandler;
    private final @Nullable RecordInterceptor<K, V> recordInterceptor;
    private final ConsumerInterceptorChain<K, V> interceptorChain;
    private final @Nullable TopicProvisioner topicProvisioner;
    private final AsyncTaskExecutor listenerTaskExecutor;
    private final String defaultGroupId;
    private final int defaultConcurrency;
    private final ContainerProperties.AckMode defaultAckMode;
    private final SerializationFormat defaultKeyFormat;
    private final SerializationFormat defaultValueFormat;
    private final Duration asyncHandlerTimeout;
    private final boolean observationEnabled;
    private final @Nullable ObservationRegistry observationRegistry;
    private final AtomicInteger subscriptionCounter = new AtomicInteger();
    private final List<ConcurrentMessageListenerContainer<K, V>> activeContainers = new CopyOnWriteArrayList<>();

    public DefaultMessageConsumer(
            ConsumerFactory<K, V> consumerFactory, TopicCatalog topicCatalog,
            TopicNameResolver topicNameResolver, DeserializerFactory deserializerFactory,
            CommonErrorHandler commonErrorHandler, @Nullable RecordInterceptor<K, V> recordInterceptor,
            ConsumerInterceptorChain<K, V> interceptorChain, @Nullable TopicProvisioner topicProvisioner,
            AsyncTaskExecutor listenerTaskExecutor, String defaultGroupId,
            int defaultConcurrency, ContainerProperties.AckMode defaultAckMode,
            SerializationFormat defaultKeyFormat, SerializationFormat defaultValueFormat
    ) {
        this(
                consumerFactory, topicCatalog, topicNameResolver,
                deserializerFactory, commonErrorHandler, recordInterceptor,
                interceptorChain, topicProvisioner, listenerTaskExecutor,
                defaultGroupId, defaultConcurrency, defaultAckMode,
                defaultKeyFormat, defaultValueFormat, DEFAULT_ASYNC_HANDLER_TIMEOUT,
                true, null
        );
    }

    public DefaultMessageConsumer(
            ConsumerFactory<K, V> consumerFactory, TopicCatalog topicCatalog,
            TopicNameResolver topicNameResolver, DeserializerFactory deserializerFactory,
            CommonErrorHandler commonErrorHandler, @Nullable RecordInterceptor<K, V> recordInterceptor,
            ConsumerInterceptorChain<K, V> interceptorChain, @Nullable TopicProvisioner topicProvisioner,
            AsyncTaskExecutor listenerTaskExecutor, String defaultGroupId,
            int defaultConcurrency, ContainerProperties.AckMode defaultAckMode,
            SerializationFormat defaultKeyFormat, SerializationFormat defaultValueFormat,
            @Nullable Duration asyncHandlerTimeout, boolean observationEnabled,
            @Nullable ObservationRegistry observationRegistry
    ) {
        this.consumerFactory = consumerFactory;
        this.topicCatalog = topicCatalog;
        this.topicNameResolver = topicNameResolver;
        this.deserializerFactory = deserializerFactory;
        this.commonErrorHandler = commonErrorHandler;
        this.recordInterceptor = recordInterceptor;
        this.interceptorChain = interceptorChain;
        this.topicProvisioner = topicProvisioner;
        this.listenerTaskExecutor = listenerTaskExecutor;
        this.defaultGroupId = defaultGroupId;
        this.defaultConcurrency = Math.max(1, defaultConcurrency);
        this.defaultAckMode = defaultAckMode != null ? defaultAckMode : ContainerProperties.AckMode.RECORD;
        this.defaultKeyFormat = defaultKeyFormat != null ? defaultKeyFormat : SerializationFormat.STRING;
        this.defaultValueFormat = defaultValueFormat != null ? defaultValueFormat : SerializationFormat.JSON;
        this.asyncHandlerTimeout = (asyncHandlerTimeout != null && !asyncHandlerTimeout.isNegative() && !asyncHandlerTimeout.isZero())
                ? asyncHandlerTimeout : DEFAULT_ASYNC_HANDLER_TIMEOUT;
        this.observationEnabled = observationEnabled;
        this.observationRegistry = observationRegistry;
    }

    public DefaultMessageConsumer(
            ConsumerFactory<K, V> consumerFactory, TopicCatalog topicCatalog,
            TopicNameResolver topicNameResolver, DeserializerFactory deserializerFactory,
            CommonErrorHandler commonErrorHandler, @Nullable RecordInterceptor<K, V> recordInterceptor,
            ConsumerInterceptorChain<K, V> interceptorChain, @Nullable TopicProvisioner topicProvisioner,
            AsyncTaskExecutor listenerTaskExecutor, String defaultGroupId,
            int defaultConcurrency, ContainerProperties.AckMode defaultAckMode,
            SerializationFormat defaultKeyFormat, SerializationFormat defaultValueFormat,
            @Nullable Duration asyncHandlerTimeout
    ) {
        this(
                consumerFactory, topicCatalog,
                topicNameResolver, deserializerFactory,
                commonErrorHandler, recordInterceptor,
                interceptorChain, topicProvisioner,
                listenerTaskExecutor, defaultGroupId,
                defaultConcurrency, defaultAckMode,
                defaultKeyFormat, defaultValueFormat,
                asyncHandlerTimeout, true, null
        );
    }

    @Override
    public ConsumerSubscription consume(
            String topic, @Nullable Integer partition,
            @Nullable String groupId, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType, Consumer<MessageContext<K, V>> handler
    ) {
        String physicalTopic = resolveAndProvision(topic, partition);
        String effectiveGroupId = resolveGroupId(groupId);
        ContainerProperties containerProps = buildContainerProperties(physicalTopic, partition, effectiveGroupId);
        containerProps.setAckMode(defaultAckMode);
        containerProps.setMessageListener((MessageListener<K, V>) record -> invokeSyncHandler(record, handler));
        return startContainer(physicalTopic, effectiveGroupId, partition, concurrency, payloadType, containerProps);
    }

    @Override
    public ConsumerSubscription consumeAsync(
            String topic, @Nullable Integer partition, @Nullable String groupId,
            @Nullable Integer concurrency, @Nullable Class<V> payloadType,
            Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler
    ) {
        String physicalTopic = resolveAndProvision(topic, partition);
        String effectiveGroupId = resolveGroupId(groupId);
        ContainerProperties containerProps = buildContainerProperties(physicalTopic, partition, effectiveGroupId);
        containerProps.setAckMode(defaultAckMode);
        containerProps.setMessageListener((MessageListener<K, V>) record -> invokeAsyncHandler(record, asyncHandler));
        return startContainer(physicalTopic, effectiveGroupId, partition, concurrency, payloadType, containerProps);
    }

    @Override
    public ConsumerSubscription consumeBatch(
            String topic, @Nullable String groupId, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType, Consumer<BatchMessageContext<K, V>> batchHandler
    ) {
        String physicalTopic = resolveAndProvision(topic, null);
        String effectiveGroupId = resolveGroupId(groupId);
        ContainerProperties containerProps = buildContainerProperties(physicalTopic, null, effectiveGroupId);
        containerProps.setAckMode(ContainerProperties.AckMode.BATCH);
        containerProps.setMessageListener((BatchMessageListener<K, V>) records -> {
            List<MessageContext<K, V>> contexts = records.stream()
                    .map(RecordContextMapper::toContext)
                    .toList();
            contexts.forEach(interceptorChain::notifyBeforeHandle);
            batchHandler.accept(new BatchMessageContext<>(contexts));
            contexts.forEach(interceptorChain::notifyAfterHandle);
        });
        return startContainer(physicalTopic, effectiveGroupId, null, concurrency, payloadType, containerProps);
    }

    @Override
    public ConsumerSubscription consumeBatchAsync(
            String topic, @Nullable String groupId, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType, Function<BatchMessageContext<K, V>, CompletableFuture<Void>> asyncBatchHandler
    ) {
        return consumeBatch(topic, groupId, concurrency, payloadType, batch -> {
            try {
                asyncBatchHandler.apply(batch).get(asyncHandlerTimeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for async batch handler", ex);
            } catch (TimeoutException | ExecutionException ex) {
                Throwable cause = ex instanceof ExecutionException ? unwrap(ex) : ex;
                if (cause instanceof RuntimeException runtimeException) throw runtimeException;
                throw new IllegalStateException("Async batch handler failed", cause);
            }
        });
    }

    @Override
    public Optional<MessageContext<K, V>> pollOnce(
            String topic, @Nullable String groupId,
            @Nullable Class<V> payloadType, Duration timeout
    ) {
        String physicalTopic = resolveAndProvision(topic, null);
        String effectiveGroupId = (groupId == null || groupId.isBlank())
                ? defaultGroupId + "-poll-" + UUID.randomUUID() : groupId;
        Duration effectiveTimeout = timeout != null ? timeout : Duration.ofSeconds(5);
        ConsumerFactory<K, V> factory = resolveConsumerFactory(physicalTopic, payloadType);
        try (org.apache.kafka.clients.consumer.Consumer<K, V> consumer = factory.createConsumer(effectiveGroupId, null)) {
            consumer.subscribe(List.of(physicalTopic));
            long deadline = System.nanoTime() + effectiveTimeout.toNanos();
            while (System.nanoTime() < deadline) {
                Duration remaining = Duration.ofNanos(Math.max(1_000_000L, deadline - System.nanoTime()));
                Duration slice = remaining.compareTo(Duration.ofMillis(250)) > 0 ? Duration.ofMillis(250) : remaining;
                ConsumerRecords<K, V> records = consumer.poll(slice);
                if (!records.isEmpty()) {
                    ConsumerRecord<K, V> first = records.iterator().next();
                    consumer.commitSync();
                    return Optional.of(RecordContextMapper.toContext(first));
                }
            }
            return Optional.empty();
        }
    }

    @Override
    public CompletableFuture<Optional<MessageContext<K, V>>> pollOnceAsync(
            String topic, @Nullable String groupId,
            @Nullable Class<V> payloadType, Duration timeout
    ) {
        return CompletableFuture.supplyAsync(() -> pollOnce(topic, groupId, payloadType, timeout), listenerTaskExecutor);
    }

    private void invokeAsyncHandler(ConsumerRecord<K, V> record, Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler) {
        MessageContext<K, V> context = RecordContextMapper.toContext(record);
        interceptorChain.notifyBeforeHandle(context);
        try {
            CompletableFuture<Void> future = asyncHandler.apply(context);
            if (future != null) future.get(asyncHandlerTimeout.toMillis(), TimeUnit.MILLISECONDS);
            interceptorChain.notifyAfterHandle(context);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            KafkaConsumeException consumeEx = new KafkaConsumeException(record.topic(), record.partition(), record.offset(), "Interrupted while executing async consumer handler", ex);
            interceptorChain.notifyError(record, consumeEx);
            throw consumeEx;
        } catch (TimeoutException | ExecutionException ex) {
            Throwable cause = unwrap(ex);
            RuntimeException toThrow = cause instanceof RuntimeException runtimeException
                    ? runtimeException
                    : new KafkaConsumeException(record.topic(), record.partition(), record.offset(), "Async consumer handler failed", cause);
            interceptorChain.notifyError(record, toThrow);
            throw toThrow;
        } catch (RuntimeException ex) {
            interceptorChain.notifyError(record, ex);
            throw ex;
        }
    }

    private Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException
                || current instanceof ExecutionException) && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private String resolveAndProvision(String topic, @Nullable Integer partition) {
        String physicalTopic = topicNameResolver.resolve(topic);
        if (topicProvisioner != null && partition != null) topicProvisioner.ensureTopic(physicalTopic, partition + 1);
        return physicalTopic;
    }

    private String resolveGroupId(@Nullable String groupId) {
        return (groupId == null || groupId.isBlank()) ? defaultGroupId : groupId;
    }

    private ContainerProperties buildContainerProperties(
            String physicalTopic, @Nullable Integer partition, String groupId
    ) {
        ContainerProperties props = partition != null
                ? new ContainerProperties(new TopicPartitionOffset(physicalTopic, partition))
                : new ContainerProperties(physicalTopic);
        props.setGroupId(groupId);
        props.setMissingTopicsFatal(false);
        props.setListenerTaskExecutor(listenerTaskExecutor);
        props.setObservationEnabled(observationEnabled);
        if (observationRegistry != null) props.setObservationRegistry(observationRegistry);
        return props;
    }

    private void invokeSyncHandler(ConsumerRecord<K, V> record, Consumer<MessageContext<K, V>> handler) {
        MessageContext<K, V> context = RecordContextMapper.toContext(record);
        interceptorChain.notifyBeforeHandle(context);
        try {
            handler.accept(context);
            interceptorChain.notifyAfterHandle(context);
        } catch (RuntimeException ex) {
            interceptorChain.notifyError(record, ex);
            throw ex;
        }
    }

    private ConsumerSubscription startContainer(
            String physicalTopic, String groupId,
            @Nullable Integer partition, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType, ContainerProperties containerProps
    ) {
        ConsumerFactory<K, V> factory = resolveConsumerFactory(physicalTopic, payloadType);
        ConcurrentMessageListenerContainer<K, V> container = new ConcurrentMessageListenerContainer<>(factory, containerProps);
        container.setCommonErrorHandler(commonErrorHandler);
        if (recordInterceptor != null) container.setRecordInterceptor(recordInterceptor);
        int effectiveConcurrency = partition != null
                ? 1 : Math.max(1, concurrency != null ? concurrency : defaultConcurrency);
        container.setConcurrency(effectiveConcurrency);
        String subscriptionId = "kafka-sub-" + subscriptionCounter.incrementAndGet() + "-" + physicalTopic;
        container.setBeanName(subscriptionId);
        container.start();
        activeContainers.add(container);
        return new ContainerConsumerSubscription<>(subscriptionId, physicalTopic, groupId, container, activeContainers, listenerTaskExecutor);
    }

    @SuppressWarnings("unchecked")
    private ConsumerFactory<K, V> resolveConsumerFactory(String physicalTopic, @Nullable Class<V> payloadType) {
        Optional<TopicDefinition> definition = topicCatalog.find(physicalTopic);
        if (payloadType == null && definition.isEmpty()) return consumerFactory;
        SerializationFormat keyFormat = definition.map(TopicDefinition::keySerialization).orElse(defaultKeyFormat);
        SerializationFormat valueFormat = definition.map(TopicDefinition::valueSerialization).orElse(defaultValueFormat);
        Class<K> keyType = definition.map(d -> (Class<K>) d.keyType()).orElse(null);
        Class<V> effectiveValueType = payloadType != null
                ? payloadType : definition.map(d -> (Class<V>) d.valueType()).orElse(null);
        try (Deserializer<K> keyDeserializer = deserializerFactory.createKeyDeserializer(keyFormat, keyType)) {
            try (Deserializer<V> valueDeserializer = deserializerFactory.createValueDeserializer(valueFormat, effectiveValueType)) {
                return new DefaultKafkaConsumerFactory<>(consumerFactory.getConfigurationProperties(), () -> keyDeserializer, () -> valueDeserializer);
            }
        }
    }

    @Override
    public void destroy() {
        for (ConcurrentMessageListenerContainer<K, V> container : activeContainers) {
            container.stop();
        }
        activeContainers.clear();
    }

    private record ContainerConsumerSubscription<K, V>(
            String subscriptionId,
            String topic,
            String groupId,
            ConcurrentMessageListenerContainer<K, V> container,
            List<ConcurrentMessageListenerContainer<K, V>> activeContainers,
            AsyncTaskExecutor executor
    ) implements ConsumerSubscription {

        @Override
        public boolean isRunning() {
            return container.isRunning();
        }

        @Override
        public void pause() {
            container.pause();
        }

        @Override
        public void resume() {
            container.resume();
        }

        @Override
        public CompletableFuture<Void> stopAsync() {
            return CompletableFuture.runAsync(this::stop, executor);
        }

        @Override
        public void stop() {
            container.stop();
            activeContainers.remove(container);
        }
    }
}
