package kafka.autoconfigure.configuration;

import kafka.autoconfigure.client.DefaultKafkaClient;
import kafka.autoconfigure.properties.KafkaProperties;
import kafka.consumer.listener.KafkaMessageConsumer;
import kafka.core.client.KafkaClient;
import kafka.core.metadata.CorrelationIdGenerator;
import kafka.core.metadata.DefaultHeaderEnricher;
import kafka.core.metadata.HeaderEnricher;
import kafka.core.metadata.UuidCorrelationIdGenerator;
import kafka.core.model.TopicDefinition;
import kafka.core.serialization.DefaultDeserializerFactory;
import kafka.core.serialization.DeserializerFactory;
import kafka.core.serialization.KafkaSerializerFactory;
import kafka.core.serialization.KeyDeserializer;
import kafka.core.serialization.KeySerializer;
import kafka.core.serialization.SerializerFactory;
import kafka.core.serialization.ValueDeserializer;
import kafka.core.serialization.ValueSerializer;
import kafka.core.topic.DefaultTopicCatalog;
import kafka.core.topic.DefaultTopicNameResolver;
import kafka.core.topic.DefaultTopicPartitionSelector;
import kafka.core.topic.TopicCatalog;
import kafka.core.topic.TopicCustomizer;
import kafka.core.topic.TopicNameResolver;
import kafka.core.topic.TopicPartitionSelector;
import kafka.core.topic.TopicProvisioner;
import kafka.producer.MessageProducer;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.core.task.VirtualThreadTaskExecutor;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Core Spring Boot auto-configuration for the Spring Kafka Starter library.
 * Enabled automatically when Kafka is on the classpath unless {@code kafka.starter.enabled=false}.
 */
@AutoConfiguration(beforeName = "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration")
@ConditionalOnClass({KafkaTemplate.class, AdminClientConfig.class})
@ConditionalOnProperty(prefix = "kafka.starter", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(KafkaProperties.class)
public class KafkaCoreAutoConfiguration {

    @Bean(name = "kafkaVirtualThreadExecutor")
    @ConditionalOnMissingBean(name = "kafkaVirtualThreadExecutor")
    public AsyncTaskExecutor kafkaVirtualThreadExecutor(KafkaProperties properties) {
        if (properties.isVirtualThreads()) return new VirtualThreadTaskExecutor("kafka-vt-");
        return new SimpleAsyncTaskExecutor("kafka-pt-");
    }

    @Bean
    @ConditionalOnMissingBean
    public TopicCatalog topicCatalog(KafkaProperties properties, ObjectProvider<TopicDefinition> beanDefinitions) {
        DefaultTopicCatalog catalog = new DefaultTopicCatalog();
        properties.getTopics().forEach((logicalKey, tp) -> {
            String physicalName = (tp.getName() == null || tp.getName().isBlank()) ? logicalKey : tp.getName();
            catalog.register(TopicDefinition.builder(physicalName)
                    .logicalName(logicalKey)
                    .partitions(tp.getPartitions())
                    .replicas(tp.getReplicas())
                    .keySerialization(tp.getKeySerialization())
                    .valueSerialization(tp.getValueSerialization())
                    .keyType(tp.getKeyType())
                    .valueType(tp.getValueType())
                    .dltEnabled(tp.isDltEnabled())
                    .dltPartitions(tp.getDltPartitions())
                    .configs(tp.getConfigs())
                    .build());
        });
        beanDefinitions.orderedStream().forEach(catalog::register);
        return catalog;
    }

    @Bean
    @ConditionalOnMissingBean
    public TopicNameResolver topicNameResolver(TopicCatalog topicCatalog) {
        return new DefaultTopicNameResolver(topicCatalog);
    }

    @Bean
    @ConditionalOnMissingBean(TopicPartitionSelector.class)
    public TopicPartitionSelector<?, ?> topicPartitionSelector() {
        return new DefaultTopicPartitionSelector<>();
    }

    @Bean
    @ConditionalOnMissingBean
    public CorrelationIdGenerator correlationIdGenerator() {
        return new UuidCorrelationIdGenerator();
    }

    @Bean
    @ConditionalOnMissingBean(HeaderEnricher.class)
    public HeaderEnricher<?, ?> headerEnricher(
            KafkaProperties properties, Environment environment,
            CorrelationIdGenerator correlationIdGenerator
    ) {
        String sourceService = KafkaPropertySupport.resolveClientId(properties, environment);
        return new DefaultHeaderEnricher<>(sourceService, correlationIdGenerator);
    }

    @Bean
    @ConditionalOnMissingBean
    public SerializerFactory kafkaSerializerFactory(
            KafkaProperties properties, ObjectProvider<JsonMapper> jsonMapperProvider,
            ObjectProvider<KeySerializer<?>> customKeySerializer,
            ObjectProvider<ValueSerializer<?>> customValueSerializer
    ) {
        return new KafkaSerializerFactory(
                jsonMapperProvider.getIfAvailable(),
                properties.getProducer().isAddTypeHeaders(),
                customKeySerializer.getIfAvailable(),
                customValueSerializer.getIfAvailable()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public DeserializerFactory kafkaDeserializerFactory(
            KafkaProperties properties,
            ObjectProvider<JsonMapper> jsonMapperProvider,
            ObjectProvider<KeyDeserializer<?>> customKeyDeserializer,
            ObjectProvider<ValueDeserializer<?>> customValueDeserializer
    ) {
        return new DefaultDeserializerFactory(
                jsonMapperProvider.getIfAvailable(),
                properties.getConsumer().getTrustedPackages(),
                properties.getConsumer().isErrorHandlingDeserializer(),
                customKeyDeserializer.getIfAvailable(),
                customValueDeserializer.getIfAvailable()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "kafka.starter.admin", name = "enabled", havingValue = "true", matchIfMissing = true)
    public KafkaAdmin kafkaAdmin(
            KafkaProperties properties, Environment environment,
            ObjectProvider<SslBundles> sslBundlesProvider
    ) {
        Map<String, Object> configs = new HashMap<>();
        KafkaPropertySupport.applyCommonClientProperties(
                configs, properties, environment,
                sslBundlesProvider.getIfAvailable(),
                "-admin"
        );
        configs.putAll(properties.getAdmin().getProperties());
        KafkaAdmin admin = new KafkaAdmin(configs);
        admin.setAutoCreate(properties.getAdmin().isAutoCreateTopics());
        admin.setFatalIfBrokerNotAvailable(properties.getAdmin().isFailFast());
        return admin;
    }

    @Bean
    @ConditionalOnMissingBean
    public TopicProvisioner topicProvisioner(
            ObjectProvider<KafkaAdmin> kafkaAdminProvider,
            TopicCatalog topicCatalog,
            ObjectProvider<TopicCustomizer> customizers,
            KafkaProperties properties
    ) {
        KafkaProperties.AdminProperties admin = properties.getAdmin();
        return new TopicProvisioner(
                kafkaAdminProvider.getIfAvailable(),
                topicCatalog, customizers.orderedStream().toList(),
                admin.isEnabled() && admin.isAutoCreateTopics(),
                admin.getDefaultPartitions(), admin.getDefaultReplicas(),
                admin.getDefaultTopicConfigs()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "kafka.starter.admin", name = "enabled", havingValue = "true", matchIfMissing = true)
    public KafkaAdmin.NewTopics starterNewTopics(
            TopicCatalog topicCatalog, TopicProvisioner topicProvisioner,
            TopicNameResolver topicNameResolver, KafkaProperties properties
    ) {
        List<NewTopic> topics = new ArrayList<>();
        String dltSuffix = properties.getConsumer().getDlt().getSuffix();
        short defaultReplicas = (short) Math.max(1, properties.getAdmin().getDefaultReplicas());
        for (TopicDefinition definition : topicCatalog.getAll()) {
            topics.add(topicProvisioner.buildNewTopic(definition));
            if (definition.dltEnabled() && properties.getConsumer().getDlt().isEnabled()) {
                String dltName = topicNameResolver.resolveDlt(definition.name(), dltSuffix);
                topics.add(TopicBuilder.name(dltName)
                        .partitions(definition.dltPartitions())
                        .replicas((short) Math.max(defaultReplicas, definition.replicas()))
                        .build());
            }
        }
        return new KafkaAdmin.NewTopics(topics.toArray(NewTopic[]::new));
    }

    @Bean
    @ConditionalOnMissingBean(KafkaClient.class)
    public KafkaClient kafkaClient(
            ObjectProvider<MessageProducer<Object, Object>> producerProvider,
            ObjectProvider<KafkaMessageConsumer<Object, Object>> consumerProvider
    ) {
        return new DefaultKafkaClient(producerProvider, consumerProvider);
    }
}
