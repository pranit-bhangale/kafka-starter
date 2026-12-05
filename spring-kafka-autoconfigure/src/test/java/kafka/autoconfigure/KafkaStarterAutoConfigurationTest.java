package kafka.autoconfigure;

import io.micrometer.observation.ObservationRegistry;
import kafka.autoconfigure.configuration.KafkaConsumerAutoConfiguration;
import kafka.autoconfigure.configuration.KafkaCoreAutoConfiguration;
import kafka.autoconfigure.configuration.KafkaProducerAutoConfiguration;
import kafka.consumer.error.KafkaErrorHandlerFactory;
import kafka.consumer.listener.KafkaMessageConsumer;
import kafka.consumer.listener.TopicHandlerRegistrar;
import kafka.core.client.KafkaClient;
import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import kafka.core.model.SerializationFormat;
import kafka.core.serialization.KeySerializer;
import kafka.core.serialization.SerializerFactory;
import kafka.core.serialization.ValueSerializer;
import kafka.core.topic.TopicCatalog;
import kafka.core.topic.TopicNameResolver;
import kafka.core.topic.TopicProvisioner;
import kafka.producer.MessageProducer;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.VirtualThreadTaskExecutor;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaStarterAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    KafkaCoreAutoConfiguration.class,
                    KafkaProducerAutoConfiguration.class,
                    KafkaConsumerAutoConfiguration.class
            ));

    @Test
    void enabledByDefaultWithZeroYamlConfiguration() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(TopicCatalog.class);
            assertThat(context).hasSingleBean(KafkaAdmin.class);
            assertThat(context).hasSingleBean(MessageProducer.class);
            assertThat(context).hasSingleBean(KafkaMessageConsumer.class);
            assertThat(context).hasSingleBean(KafkaClient.class);
            assertThat(context).hasSingleBean(KafkaTemplate.class);
            assertThat(context).hasSingleBean(ConcurrentKafkaListenerContainerFactory.class);
            assertThat(context).hasSingleBean(CommonErrorHandler.class);
            assertThat(context).hasSingleBean(TopicHandlerRegistrar.class);
            assertThat(context.getBean("kafkaVirtualThreadExecutor", AsyncTaskExecutor.class))
                    .isInstanceOf(VirtualThreadTaskExecutor.class);
            ProducerFactory<?, ?> producerFactory = context.getBean(ProducerFactory.class);
            assertThat(producerFactory.getConfigurationProperties())
                    .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                    .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
                    .containsEntry(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
            ConsumerFactory<?, ?> consumerFactory = context.getBean(ConsumerFactory.class);
            assertThat(consumerFactory.getConfigurationProperties())
                    .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "default-consumer-group")
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        });
    }

    @Test
    void disabledWhenExplicitlySetToFalse() {
        contextRunner
                .withPropertyValues("kafka.starter.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(TopicCatalog.class);
                    assertThat(context).doesNotHaveBean(MessageProducer.class);
                    assertThat(context).doesNotHaveBean(KafkaMessageConsumer.class);
                    assertThat(context).doesNotHaveBean(KafkaClient.class);
                    assertThat(context).doesNotHaveBean(TopicHandlerRegistrar.class);
                });
    }

    @Test
    void enablesCoreProducerAndConsumerIndependently() {
        contextRunner.withPropertyValues(
                        "kafka.starter.bootstrap-servers=localhost:9092",
                        "kafka.starter.admin.properties.request.timeout.ms=200",
                        "kafka.starter.admin.properties.default.api.timeout.ms=200",
                        "kafka.starter.topics.orders.name=orders.events",
                        "kafka.starter.topics.orders.partitions=4",
                        "kafka.starter.topics.orders.value-serialization=JSON",
                        "kafka.starter.producer.enabled=true",
                        "kafka.starter.consumer.enabled=false"
                )
                .run(context -> {
                    assertThat(context).hasSingleBean(TopicCatalog.class);
                    assertThat(context).hasSingleBean(KafkaAdmin.class);
                    assertThat(context).hasSingleBean(KafkaAdmin.NewTopics.class);
                    assertThat(context).hasSingleBean(MessageProducer.class);
                    assertThat(context).hasSingleBean(KafkaClient.class);
                    assertThat(context).hasSingleBean(KafkaTemplate.class);
                    assertThat(context).doesNotHaveBean(ConcurrentKafkaListenerContainerFactory.class);
                    assertThat(context).doesNotHaveBean(TopicHandlerRegistrar.class);

                    TopicCatalog catalog = context.getBean(TopicCatalog.class);
                    assertThat(catalog.getRequired("orders").name()).isEqualTo("orders.events");
                    assertThat(catalog.getRequired("orders").partitions()).isEqualTo(4);
                    assertThat(catalog.getRequired("orders").valueSerialization()).isEqualTo(SerializationFormat.JSON);
                });
    }

    @Test
    void enablesConsumerAndErrorHandlingWhenProducerDisabled() {
        contextRunner
                .withPropertyValues(
                        "kafka.starter.producer.enabled=false",
                        "kafka.starter.consumer.enabled=true",
                        "kafka.starter.consumer.group-id=billing-service",
                        "kafka.starter.consumer.retry.max-attempts=4"
                )
                .run(context -> {
                    assertThat(context).doesNotHaveBean(MessageProducer.class);
                    assertThat(context).hasSingleBean(KafkaClient.class);
                    assertThat(context).hasSingleBean(ConcurrentKafkaListenerContainerFactory.class);
                    assertThat(context).hasSingleBean(CommonErrorHandler.class);
                    assertThat(context).hasSingleBean(TopicHandlerRegistrar.class);
                });
    }

    @Test
    void derivesGroupIdFromSpringApplicationNameByDefault() {
        contextRunner.withPropertyValues("spring.application.name=order-service")
                .run(context -> {
                    ConsumerFactory<?, ?> consumerFactory = context.getBean(ConsumerFactory.class);
                    assertThat(consumerFactory.getConfigurationProperties())
                            .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "order-service-group");
                });
    }

    @Test
    void clientCustomBeansOverrideStarterDefaults() {
        contextRunner.withUserConfiguration(ClientCustomOverridesConfig.class)
                .withPropertyValues(
                        "kafka.starter.producer.key-serialization=CUSTOM",
                        "kafka.starter.producer.value-serialization=CUSTOM"
                )
                .run(context -> {
                    assertThat(context.getBean(TopicNameResolver.class).resolve("orders"))
                            .isEqualTo("custom.orders");
                    assertThat(context.getBean(MessageProducer.class))
                            .isSameAs(context.getBean("customProducer"));
                    assertThat(context.getBean(CommonErrorHandler.class))
                            .isSameAs(context.getBean("customErrorHandlerFromFactory"));

                    SerializerFactory serializerFactory = context.getBean(SerializerFactory.class);
                    assertThat(serializerFactory.createKeySerializer(SerializationFormat.CUSTOM))
                            .isSameAs(context.getBean("customKeySerializer"));
                    assertThat(serializerFactory.createValueSerializer(SerializationFormat.CUSTOM))
                            .isSameAs(context.getBean("customValueSerializer"));
                });
    }

    @Test
    void configuresSecuritySslBundlePollTuningReplicationAndObservation() {
        SslBundle mockBundle = org.mockito.Mockito.mock(SslBundle.class);
        DefaultSslBundleRegistry sslRegistry = new DefaultSslBundleRegistry("kafka-tls", mockBundle);
        ObservationRegistry observationRegistry = ObservationRegistry.create();
        contextRunner.withBean(SslBundles.class, () -> sslRegistry)
                .withBean(ObservationRegistry.class, () -> observationRegistry)
                .withPropertyValues(
                        "kafka.starter.bootstrap-servers=broker1:9093,broker2:9093",
                        "kafka.starter.security.protocol=SASL_SSL",
                        "kafka.starter.security.sasl-mechanism=SCRAM-SHA-512",
                        "kafka.starter.security.sasl-jaas-config=org.apache.kafka.common.security.scram.ScramLoginModule required;",
                        "kafka.starter.ssl.bundle=kafka-tls",
                        "kafka.starter.admin.default-replicas=3",
                        "kafka.starter.admin.default-topic-configs.min.insync.replicas=2",
                        "kafka.starter.consumer.async-handler-timeout=15s",
                        "kafka.starter.consumer.max-poll-interval=10m",
                        "kafka.starter.consumer.max-poll-records=250",
                        "kafka.starter.consumer.session-timeout=30s",
                        "kafka.starter.consumer.heartbeat-interval=5s"
                )
                .run(context -> {
                    ProducerFactory<?, ?> producerFactory = context.getBean(ProducerFactory.class);
                    assertThat(producerFactory.getConfigurationProperties())
                            .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                            .containsEntry(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512")
                            .containsEntry(SslBundle.class.getName(), mockBundle);
                    ConsumerFactory<?, ?> consumerFactory = context.getBean(ConsumerFactory.class);
                    assertThat(consumerFactory.getConfigurationProperties())
                            .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                            .containsEntry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600_000)
                            .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 250)
                            .containsEntry(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30_000)
                            .containsEntry(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 5_000)
                            .containsEntry(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG,
                                    "org.springframework.boot.kafka.autoconfigure.SslBundleSslEngineFactory");
                    TopicProvisioner provisioner = context.getBean(TopicProvisioner.class);
                    NewTopic replicated = provisioner.buildNewTopic(
                            kafka.core.model.TopicDefinition.builder("prod.orders").partitions(6).build());
                    assertThat(replicated.replicationFactor()).isEqualTo((short) 3);
                    assertThat(replicated.configs()).containsEntry("min.insync.replicas", "2");
                    ConcurrentKafkaListenerContainerFactory<?, ?> containerFactory =
                            context.getBean(ConcurrentKafkaListenerContainerFactory.class);
                    assertThat(containerFactory.getContainerProperties().isObservationEnabled()).isTrue();
                    assertThat(containerFactory.getContainerProperties().getObservationRegistry())
                            .isSameAs(observationRegistry);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class ClientCustomOverridesConfig {

        @Bean
        TopicNameResolver customTopicNameResolver() {
            return topic -> "custom." + topic;
        }

        @Bean
        MessageProducer<String, String> customProducer() {
            return new MessageProducer<>() {
                
                @Override
                public PublishResult<String, String> send(MessageEnvelope<String, String> envelope, Duration timeout) {
                    return null;
                }

                @Override
                public CompletableFuture<List<PublishResult<String, String>>> sendBatchAsync(
                        List<MessageEnvelope<String, String>> envelopes) {
                    return CompletableFuture.completedFuture(List.of());
                }

                @Override
                public PublishResult<String, String> send(MessageEnvelope<String, String> envelope) {
                    return null;
                }

                @Override
                public CompletableFuture<PublishResult<String, String>> sendAsync(MessageEnvelope<String, String> envelope) {
                    return CompletableFuture.completedFuture(null);
                }
            };
        }

        @Bean
        CommonErrorHandler customErrorHandlerFromFactory() {
            return new DefaultErrorHandler();
        }

        @Bean
        KafkaErrorHandlerFactory customErrorHandlerFactory(CommonErrorHandler customErrorHandlerFromFactory) {
            return () -> customErrorHandlerFromFactory;
        }

        @Bean
        KeySerializer<String> customKeySerializer() {
            return (topic, data) -> data == null ? null : data.getBytes();
        }

        @Bean
        ValueSerializer<String> customValueSerializer() {
            return (topic, data) -> data == null ? null : data.getBytes();
        }
    }
}
