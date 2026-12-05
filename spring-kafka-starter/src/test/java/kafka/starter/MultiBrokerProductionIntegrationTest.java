package kafka.starter;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import kafka.consumer.handler.AsyncTopicMessageHandler;
import kafka.consumer.handler.TopicMessageHandler;
import kafka.core.client.KafkaClient;
import kafka.core.model.MessageContext;
import kafka.core.model.PublishResult;
import kafka.core.topic.TopicProvisioner;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        classes = MultiBrokerProductionIntegrationTest.TestApp.class,
        properties = {
                "spring.application.name=prod-cluster-demo",
                "kafka.starter.bootstrap-servers=${spring.embedded.kafka.brokers}",
                "kafka.starter.admin.default-replicas=3",
                "kafka.starter.admin.default-topic-configs.min.insync.replicas=2",
                "kafka.starter.consumer.async-handler-timeout=250ms",
                "kafka.starter.consumer.retry.max-attempts=1"
        }
)
@EmbeddedKafka(
        count = 3,
        partitions = 3,
        brokerProperties = {
                "offsets.topic.num.partitions=3",
                "offsets.topic.replication.factor=3",
                "transaction.state.log.replication.factor=3",
                "transaction.state.log.min.isr=2",
                "default.replication.factor=3",
                "min.insync.replicas=2",
                "controller.quorum.fetch.timeout.ms=10000",
                "controller.quorum.election.timeout.ms=3000",
                "controlled.shutdown.enable=false"
        },
        topics = {"prod.orders", "prod.poison", "prod.poison.dlt", "prod.timeout", "prod.timeout.dlt"}
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class MultiBrokerProductionIntegrationTest {

    @Autowired
    private KafkaClient kafkaClient;

    @Autowired
    private TopicProvisioner topicProvisioner;

    @Autowired
    private KafkaAdmin kafkaAdmin;

    @Autowired
    private TestApp app;

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    @Test
    void provisionsReplicatedTopicsWithMinIsrAndDeliversAcrossThreeBrokers() throws Exception {
        topicProvisioner.ensureTopic("prod.auto.replicated", 3);
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            Awaitility.await().atMost(Duration.ofSeconds(15))
                    .ignoreExceptions()
                    .untilAsserted(() -> {
                        TopicDescription description = admin.describeTopics(List.of("prod.auto.replicated"))
                                .allTopicNames().get(5, TimeUnit.SECONDS).get("prod.auto.replicated");
                        assertThat(description.partitions()).hasSize(3);
                        assertThat(description.partitions().getFirst().replicas()).hasSize(3);
                    });
        }
        OrderPayload payload = new OrderPayload("MB-1", 42.0);
        PublishResult<String, OrderPayload> result = kafkaClient.produce("prod.orders", 2, "MB-1", payload);
        assertThat(result.partition()).isEqualTo(2);
        assertThat(app.ordersLatch.await(15, TimeUnit.SECONDS)).isTrue();
        assertThat(app.receivedOrders).containsExactly(payload);
        assertThat(app.observationStarts.get()).isGreaterThan(0);
    }

    @Test
    void preservesRawPoisonPillBytesVerbatimOnDeadLetterTopic() throws Exception {
        byte[] malformedJson = "{not-valid-json".getBytes(StandardCharsets.UTF_8);
        Map<String, Object> rawProps = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        KafkaTemplate<String, byte[]> rawTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(rawProps, StringSerializer::new, ByteArraySerializer::new)
        );
        rawTemplate.send("prod.poison", "bad-key", malformedJson).get(15, TimeUnit.SECONDS);
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.GROUP_ID_CONFIG, "poison-dlt-verifier",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
        );
        try (KafkaConsumer<String, byte[]> dltConsumer =
                     new KafkaConsumer<>(consumerProps, new StringDeserializer(), new ByteArrayDeserializer())) {
            dltConsumer.subscribe(List.of("prod.poison.dlt"));
            Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                var records = dltConsumer.poll(Duration.ofMillis(300));
                assertThat(records.isEmpty()).isFalse();
                ConsumerRecord<String, byte[]> rec = records.iterator().next();
                assertThat(rec.key()).isEqualTo("bad-key");
                assertThat(rec.value()).isEqualTo(malformedJson);
            });
        }
    }

    @Test
    void enforcesConfiguredAsyncHandlerTimeoutAndRoutesTimedOutMessageToDlt() throws Exception {
        OrderPayload slowPayload = new OrderPayload("SLOW-1", 99.0);
        kafkaClient.produce("prod.timeout", "SLOW-1", slowPayload);
        assertThat(app.timeoutDltLatch.await(15, TimeUnit.SECONDS)).isTrue();
        assertThat(app.timeoutDltReceived).containsExactly(slowPayload);
    }

    public record OrderPayload(String id, double total) {
    }

    @SpringBootApplication
    static class TestApp {

        final CountDownLatch ordersLatch = new CountDownLatch(1);
        final CountDownLatch timeoutDltLatch = new CountDownLatch(1);
        final List<OrderPayload> receivedOrders = new CopyOnWriteArrayList<>();
        final List<OrderPayload> timeoutDltReceived = new CopyOnWriteArrayList<>();
        final AtomicInteger observationStarts = new AtomicInteger();

        @Bean
        ObservationRegistry observationRegistry() {
            ObservationRegistry registry = ObservationRegistry.create();
            registry.observationConfig().observationHandler(new ObservationHandler<>() {

                @Override
                public void onStart(Observation.@NonNull Context context) {
                    observationStarts.incrementAndGet();
                }

                @Override
                public boolean supportsContext(Observation.@NonNull Context context) {
                    return true;
                }
            });
            return registry;
        }

        @Bean
        TopicMessageHandler<String, OrderPayload> replicatedOrderHandler() {
            return new TopicMessageHandler<>() {

                @Override
                public String topic() {
                    return "prod.orders";
                }

                @Override
                public Class<OrderPayload> payloadType() {
                    return OrderPayload.class;
                }

                @Override
                public void handle(MessageContext<String, OrderPayload> context) {
                    receivedOrders.add(context.payload());
                    ordersLatch.countDown();
                }
            };
        }

        @Bean
        TopicMessageHandler<String, OrderPayload> poisonHandler() {
            return new TopicMessageHandler<>() {

                @Override
                public String topic() {
                    return "prod.poison";
                }

                @Override
                public Class<OrderPayload> payloadType() {
                    return OrderPayload.class;
                }

                @Override
                public void handle(MessageContext<String, OrderPayload> context) {
                    // Malformed JSON fails in ErrorHandlingDeserializer before reaching here
                }
            };
        }

        @Bean
        AsyncTopicMessageHandler<String, OrderPayload> slowTimeoutHandler() {
            return new AsyncTopicMessageHandler<>() {

                @Override
                public String topic() {
                    return "prod.timeout";
                }

                @Override
                public Class<OrderPayload> payloadType() {
                    return OrderPayload.class;
                }

                @Override
                public CompletableFuture<Void> handleAsync(MessageContext<String, OrderPayload> context) {
                    return CompletableFuture.runAsync(() -> {
                        try {
                            Thread.sleep(2000);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    });
                }
            };
        }

        @Bean
        TopicMessageHandler<String, OrderPayload> timeoutDltHandler() {
            return new TopicMessageHandler<>() {

                @Override
                public String topic() {
                    return "prod.timeout.dlt";
                }

                @Override
                public Class<OrderPayload> payloadType() {
                    return OrderPayload.class;
                }

                @Override
                public void handle(MessageContext<String, OrderPayload> context) {
                    timeoutDltReceived.add(context.payload());
                    timeoutDltLatch.countDown();
                }
            };
        }
    }
}
