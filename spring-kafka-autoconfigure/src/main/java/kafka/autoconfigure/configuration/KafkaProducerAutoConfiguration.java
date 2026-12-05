package kafka.autoconfigure.configuration;

import io.micrometer.observation.ObservationRegistry;
import kafka.autoconfigure.properties.KafkaProperties;
import kafka.core.metadata.HeaderEnricher;
import kafka.core.serialization.SerializerFactory;
import kafka.core.topic.TopicNameResolver;
import kafka.core.topic.TopicPartitionSelector;
import kafka.core.topic.TopicProvisioner;
import kafka.producer.DefaultMessageProducer;
import kafka.producer.DefaultProducerFactory;
import kafka.producer.LoggingFailureHandler;
import kafka.producer.MessageProducer;
import kafka.producer.ProducerFactory;
import kafka.producer.ProducerFailureHandler;
import kafka.producer.ProducerInterceptor;
import kafka.producer.ProducerInterceptorChain;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.HashMap;
import java.util.Map;

/**
 * Producer auto-configuration providing zero-YAML optimized {@link org.springframework.kafka.core.ProducerFactory},
 * {@link KafkaTemplate}, Micrometer {@link ObservationRegistry} wiring, and {@link MessageProducer}.
 */
@AutoConfiguration(
        after = KafkaCoreAutoConfiguration.class,
        beforeName = "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration"
)
@ConditionalOnClass(KafkaTemplate.class)
@ConditionalOnProperty(prefix = "kafka.starter", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(prefix = "kafka.starter.producer", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaProducerAutoConfiguration {

    @Bean(name = "kafkaProducerFactory")
    @ConditionalOnMissingBean(org.springframework.kafka.core.ProducerFactory.class)
    public org.springframework.kafka.core.ProducerFactory<Object, Object> kafkaProducerFactory(
            KafkaProperties properties, Environment environment,
            SerializerFactory serializerFactory, ObjectProvider<SslBundles> sslBundlesProvider
    ) {
        KafkaProperties.ProducerProperties producer = properties.getProducer();
        Map<String, Object> configs = new HashMap<>();
        KafkaPropertySupport.applyCommonClientProperties(
                configs, properties, environment,
                sslBundlesProvider.getIfAvailable(),
                "-producer"
        );
        configs.put(ProducerConfig.ACKS_CONFIG, producer.getAcks());
        configs.put(ProducerConfig.RETRIES_CONFIG, producer.getRetries());
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, producer.isIdempotence());
        configs.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, producer.getCompressionType());
        configs.put(ProducerConfig.BATCH_SIZE_CONFIG, producer.getBatchSize());
        configs.put(ProducerConfig.LINGER_MS_CONFIG, producer.getLingerMs());
        configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        configs.putAll(producer.getProperties());
        try (Serializer<Object> keySerializer = serializerFactory.createKeySerializer(producer.getKeySerialization())) {
            try (Serializer<Object> valueSerializer = serializerFactory.createValueSerializer(producer.getValueSerialization())) {
                return new DefaultKafkaProducerFactory<>(configs, () -> keySerializer, () -> valueSerializer);
            }
        }
    }

    @Bean(name = "kafkaTemplate")
    @ConditionalOnMissingBean(KafkaTemplate.class)
    public KafkaTemplate<Object, Object> kafkaTemplate(
            org.springframework.kafka.core.ProducerFactory<Object, Object> producerFactory,
            KafkaProperties properties,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        KafkaTemplate<Object, Object> template = new KafkaTemplate<>(producerFactory);
        template.setObservationEnabled(properties.isObservationEnabled());
        ObservationRegistry registry = observationRegistryProvider.getIfAvailable();
        if (registry != null) template.setObservationRegistry(registry);
        return template;
    }

    @Bean
    @ConditionalOnMissingBean(ProducerFactory.class)
    @SuppressWarnings("unchecked")
    public ProducerFactory<Object, Object> producerRecordFactory(
            TopicNameResolver topicNameResolver,
            TopicPartitionSelector<?, ?> partitionSelector,
            HeaderEnricher<?, ?> headerEnricher
    ) {
        return new DefaultProducerFactory<>(
                topicNameResolver,
                (TopicPartitionSelector<Object, Object>) partitionSelector,
                (HeaderEnricher<Object, Object>) headerEnricher
        );
    }

    @Bean
    @ConditionalOnMissingBean(ProducerInterceptorChain.class)
    public ProducerInterceptorChain<Object, Object> producerInterceptorChain(
            ObjectProvider<ProducerInterceptor<?, ?>> interceptors
    ) {
        return new ProducerInterceptorChain<>(interceptors.orderedStream().toList());
    }

    @Bean
    @ConditionalOnMissingBean(ProducerFailureHandler.class)
    public ProducerFailureHandler<Object, Object> kafkaProducerFailureHandler() {
        return new LoggingFailureHandler<>();
    }

    @Bean
    @ConditionalOnMissingBean(MessageProducer.class)
    public MessageProducer<Object, Object> kafkaMessageProducer(
            KafkaTemplate<Object, Object> kafkaTemplate,
            ProducerFactory<Object, Object> recordFactory,
            ProducerInterceptorChain<Object, Object> interceptorChain,
            ProducerFailureHandler<Object, Object> failureHandler,
            ObjectProvider<TopicProvisioner> topicProvisionerProvider,
            KafkaProperties properties
    ) {
        return new DefaultMessageProducer<>(
                kafkaTemplate, recordFactory,
                interceptorChain, failureHandler,
                topicProvisionerProvider.getIfAvailable(),
                properties.getProducer().getSendTimeout()
        );
    }
}
