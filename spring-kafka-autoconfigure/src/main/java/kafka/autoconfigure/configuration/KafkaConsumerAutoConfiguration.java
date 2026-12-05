package kafka.autoconfigure.configuration;

import io.micrometer.observation.ObservationRegistry;
import kafka.autoconfigure.properties.KafkaProperties;
import kafka.consumer.error.BackOffFactory;
import kafka.consumer.error.DeadLetterDestinationResolver;
import kafka.consumer.error.DefaultBackOffFactory;
import kafka.consumer.error.DefaultDeadLetterDestinationResolver;
import kafka.consumer.error.DefaultExceptionClassifier;
import kafka.consumer.error.DefaultKafkaDeadLetterRecovererProvider;
import kafka.consumer.error.DefaultKafkaErrorHandlerFactory;
import kafka.consumer.error.ExceptionClassifier;
import kafka.consumer.error.KafkaDeadLetterRecovererProvider;
import kafka.consumer.error.KafkaErrorHandlerFactory;
import kafka.consumer.error.KafkaFailureListener;
import kafka.consumer.error.LoggingKafkaFailureListener;
import kafka.consumer.handler.AsyncTopicMessageHandler;
import kafka.consumer.handler.TopicBatchMessageHandler;
import kafka.consumer.handler.TopicMessageHandler;
import kafka.consumer.interceptor.ConsumerInterceptorChain;
import kafka.consumer.interceptor.KafkaConsumerInterceptor;
import kafka.consumer.interceptor.StarterRecordInterceptor;
import kafka.consumer.listener.DefaultMessageConsumer;
import kafka.consumer.listener.KafkaMessageConsumer;
import kafka.consumer.listener.TopicHandlerRegistrar;
import kafka.consumer.retry.DefaultRetryTopicConfigurationProvider;
import kafka.consumer.retry.RetryTopicConfigurationProvider;
import kafka.core.serialization.DeserializerFactory;
import kafka.core.serialization.SerializerFactory;
import kafka.core.topic.TopicCatalog;
import kafka.core.topic.TopicNameResolver;
import kafka.core.topic.TopicProvisioner;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;

import java.util.HashMap;
import java.util.Map;

/**
 * Consumer, virtual-thread listener, retry, error handling, Micrometer observation, and DLT auto-configuration.
 */
@EnableKafka
@AutoConfiguration(
        after = {KafkaCoreAutoConfiguration.class, KafkaProducerAutoConfiguration.class},
        beforeName = "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration"
)
@ConditionalOnClass({EnableKafka.class, ConcurrentKafkaListenerContainerFactory.class})
@ConditionalOnProperty(prefix = "kafka.starter", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(prefix = "kafka.starter.consumer", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaConsumerAutoConfiguration {

    @Bean(name = "kafkaConsumerFactory")
    @ConditionalOnMissingBean(ConsumerFactory.class)
    public ConsumerFactory<Object, Object> kafkaConsumerFactory(
            KafkaProperties properties, Environment environment,
            DeserializerFactory deserializerFactory,
            ObjectProvider<SslBundles> sslBundlesProvider
    ) {
        KafkaProperties.ConsumerProperties consumer = properties.getConsumer();
        Map<String, Object> configs = new HashMap<>();
        KafkaPropertySupport.applyCommonClientProperties(
                configs, properties, environment,
                sslBundlesProvider.getIfAvailable(),
                "-consumer"
        );
        configs.put(ConsumerConfig.GROUP_ID_CONFIG, KafkaPropertySupport.resolveGroupId(properties, environment));
        configs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumer.getAutoOffsetReset());
        configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        configs.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, consumer.getPartitionAssignmentStrategy());
        configs.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) consumer.getMaxPollInterval().toMillis());
        configs.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumer.getMaxPollRecords());
        configs.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, (int) consumer.getSessionTimeout().toMillis());
        configs.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, (int) consumer.getHeartbeatInterval().toMillis());
        configs.putAll(consumer.getProperties());
        try (Deserializer<Object> keyDeserializer = deserializerFactory.createKeyDeserializer(consumer.getKeyDeserialization())) {
            try (Deserializer<Object> valueDeserializer = deserializerFactory.createValueDeserializer(consumer.getValueDeserialization())) {
                return new DefaultKafkaConsumerFactory<>(configs, () -> keyDeserializer, () -> valueDeserializer);
            }
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public ExceptionClassifier exceptionClassifier(KafkaProperties properties) {
        return new DefaultExceptionClassifier(properties.getConsumer().getRetry().getNonRetryableExceptions());
    }

    @Bean
    @ConditionalOnMissingBean
    public BackOffFactory backOffFactory(KafkaProperties properties) {
        KafkaProperties.RetryProperties retry = properties.getConsumer().getRetry();
        KafkaProperties.BackoffProperties backoff = retry.getBackoff();
        return new DefaultBackOffFactory(
                backoff.getStrategy(), retry.getMaxAttempts(),
                backoff.getInitialInterval(), backoff.getMultiplier(),
                backoff.getMaxInterval(), backoff.getJitter()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public DeadLetterDestinationResolver deadLetterDestinationResolver(
            TopicCatalog topicCatalog,
            TopicNameResolver topicNameResolver,
            KafkaProperties properties
    ) {
        return new DefaultDeadLetterDestinationResolver(
                topicCatalog, topicNameResolver,
                properties.getConsumer().getDlt().getSuffix()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaFailureListener kafkaFailureListener() {
        return new LoggingKafkaFailureListener();
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaDeadLetterRecovererProvider kafkaDeadLetterRecovererProvider(
            DeadLetterDestinationResolver destinationResolver,
            KafkaProperties properties, Environment environment,
            SerializerFactory serializerFactory,
            ObjectProvider<SslBundles> sslBundlesProvider,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        KafkaOperations<?, ?> operations = buildDltTemplate(
                properties, environment, serializerFactory,
                sslBundlesProvider.getIfAvailable(),
                observationRegistryProvider.getIfAvailable()
        );
        KafkaProperties.DltProperties dlt = properties.getConsumer().getDlt();
        return new DefaultKafkaDeadLetterRecovererProvider(
                operations, destinationResolver,
                dlt.isIncludeExceptionHeaders(),
                dlt.isVerifyPartition()
        );
    }

    private KafkaTemplate<Object, Object> buildDltTemplate(
            KafkaProperties properties, Environment environment,
            SerializerFactory serializerFactory, SslBundles sslBundles,
            ObservationRegistry observationRegistry
    ) {
        Map<String, Object> configs = new HashMap<>();
        KafkaPropertySupport.applyCommonClientProperties(
                configs, properties, environment,
                sslBundles, "-dlt-producer"
        );
        KafkaTemplate<Object, Object> template;
        try (Serializer<Object> keySerializer = serializerFactory.createKeySerializer(properties.getProducer().getKeySerialization())) {
            try (Serializer<Object> valueSerializer = serializerFactory.createDltValueSerializer(properties.getProducer().getValueSerialization())) {
                template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(configs, () -> keySerializer, () -> valueSerializer));
            }
        }
        template.setObservationEnabled(properties.isObservationEnabled());
        if (observationRegistry != null) template.setObservationRegistry(observationRegistry);
        return template;
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaErrorHandlerFactory kafkaErrorHandlerFactory(
            KafkaProperties properties, BackOffFactory backOffFactory,
            ExceptionClassifier exceptionClassifier,
            ObjectProvider<KafkaDeadLetterRecovererProvider> recovererProvider,
            ObjectProvider<KafkaFailureListener> failureListeners
    ) {
        KafkaDeadLetterRecovererProvider dltProvider = properties.getConsumer().getDlt().isEnabled()
                ? recovererProvider.getIfAvailable() : null;
        return new DefaultKafkaErrorHandlerFactory(
                properties.getConsumer().getRetry().isEnabled(),
                backOffFactory, exceptionClassifier, dltProvider,
                failureListeners.orderedStream().toList()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public CommonErrorHandler commonErrorHandler(KafkaErrorHandlerFactory errorHandlerFactory) {
        return errorHandlerFactory.create();
    }

    @Bean
    @ConditionalOnMissingBean
    public RetryTopicConfigurationProvider retryTopicConfigurationProvider(
            KafkaProperties properties, ExceptionClassifier exceptionClassifier,
            Environment environment, SerializerFactory serializerFactory,
            ObjectProvider<SslBundles> sslBundlesProvider,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        KafkaProperties.RetryProperties retry = properties.getConsumer().getRetry();
        boolean nonBlockingEnabled = retry.isEnabled()
                && retry.getMode() == KafkaProperties.RetryMode.NON_BLOCKING;
        KafkaOperations<?, ?> operations = buildDltTemplate(
                properties, environment, serializerFactory,
                sslBundlesProvider.getIfAvailable(),
                observationRegistryProvider.getIfAvailable()
        );
        return new DefaultRetryTopicConfigurationProvider(
                nonBlockingEnabled, operations,
                exceptionClassifier, retry.getMaxAttempts(),
                retry.getBackoff().getInitialInterval(),
                retry.getBackoff().getMultiplier(),
                retry.getBackoff().getMaxInterval(),
                properties.getConsumer().getDlt().getSuffix()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(
            prefix = "kafka.starter.consumer.retry",
            name = "mode",
            havingValue = "NON_BLOCKING"
    )
    public RetryTopicConfiguration starterRetryTopicConfiguration(RetryTopicConfigurationProvider provider) {
        return provider.getConfiguration();
    }

    @Bean
    @ConditionalOnMissingBean(ConsumerInterceptorChain.class)
    public ConsumerInterceptorChain<Object, Object> consumerInterceptorChain(
            ObjectProvider<KafkaConsumerInterceptor<?, ?>> interceptors
    ) {
        return new ConsumerInterceptorChain<>(interceptors.orderedStream().toList());
    }

    @Bean
    @ConditionalOnMissingBean(RecordInterceptor.class)
    public RecordInterceptor<Object, Object> starterRecordInterceptor(
            ConsumerInterceptorChain<Object, Object> interceptorChain
    ) {
        return new StarterRecordInterceptor<>(interceptorChain);
    }

    @Bean(name = "kafkaListenerContainerFactory")
    @ConditionalOnMissingBean(name = "kafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            CommonErrorHandler commonErrorHandler,
            RecordInterceptor<Object, Object> recordInterceptor,
            @Qualifier("kafkaVirtualThreadExecutor") AsyncTaskExecutor listenerTaskExecutor,
            KafkaProperties properties,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(commonErrorHandler);
        factory.setRecordInterceptor(recordInterceptor);
        factory.setConcurrency(Math.max(1, properties.getConsumer().getConcurrency()));
        ContainerProperties containerProperties = factory.getContainerProperties();
        containerProperties.setAckMode(properties.getConsumer().getAckMode());
        containerProperties.setMissingTopicsFatal(false);
        containerProperties.setListenerTaskExecutor(listenerTaskExecutor);
        containerProperties.setObservationEnabled(properties.isObservationEnabled());
        ObservationRegistry registry = observationRegistryProvider.getIfAvailable();
        if (registry != null) containerProperties.setObservationRegistry(registry);
        return factory;
    }

    @Bean
    @ConditionalOnMissingBean(KafkaMessageConsumer.class)
    public KafkaMessageConsumer<Object, Object> kafkaMessageConsumer(
            ConsumerFactory<Object, Object> consumerFactory,
            TopicCatalog topicCatalog, TopicNameResolver topicNameResolver,
            DeserializerFactory deserializerFactory, CommonErrorHandler commonErrorHandler,
            RecordInterceptor<Object, Object> recordInterceptor,
            ConsumerInterceptorChain<Object, Object> interceptorChain,
            ObjectProvider<TopicProvisioner> topicProvisionerProvider,
            @Qualifier("kafkaVirtualThreadExecutor") AsyncTaskExecutor listenerTaskExecutor,
            KafkaProperties properties, Environment environment,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        KafkaProperties.ConsumerProperties consumer = properties.getConsumer();
        return new DefaultMessageConsumer<>(
                consumerFactory, topicCatalog, topicNameResolver,
                deserializerFactory, commonErrorHandler, recordInterceptor, interceptorChain,
                topicProvisionerProvider.getIfAvailable(),
                listenerTaskExecutor, KafkaPropertySupport.resolveGroupId(properties, environment),
                consumer.getConcurrency(), consumer.getAckMode(),
                consumer.getKeyDeserialization(), consumer.getValueDeserialization(),
                consumer.getAsyncHandlerTimeout(), properties.isObservationEnabled(),
                observationRegistryProvider.getIfAvailable()
        );
    }

    @Bean
    @ConditionalOnMissingBean(TopicHandlerRegistrar.class)
    public TopicHandlerRegistrar<Object, Object> topicHandlerRegistrar(
            KafkaMessageConsumer<Object, Object> messageConsumer,
            TopicNameResolver topicNameResolver,
            ObjectProvider<TopicProvisioner> topicProvisionerProvider,
            ObjectProvider<TopicMessageHandler<?, ?>> handlers,
            ObjectProvider<AsyncTopicMessageHandler<?, ?>> asyncHandlers,
            ObjectProvider<TopicBatchMessageHandler<?, ?>> batchHandlers
    ) {
        return new TopicHandlerRegistrar<>(
                messageConsumer, topicNameResolver,
                topicProvisionerProvider.getIfAvailable(),
                handlers.orderedStream().toList(),
                asyncHandlers.orderedStream().toList(),
                batchHandlers.orderedStream().toList()
        );
    }
}
