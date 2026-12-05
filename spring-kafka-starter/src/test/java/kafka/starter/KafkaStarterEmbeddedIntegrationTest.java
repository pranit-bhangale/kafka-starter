package kafka.starter;

import kafka.consumer.handler.AsyncTopicMessageHandler;
import kafka.consumer.handler.TopicMessageHandler;
import kafka.core.client.ConsumerSubscription;
import kafka.core.client.KafkaClient;
import kafka.core.exception.NonRetryableKafkaException;
import kafka.core.model.MessageContext;
import kafka.core.model.PublishResult;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        classes = KafkaStarterEmbeddedIntegrationTest.TestApp.class,
        properties = {
                "spring.application.name=zero-yaml-demo",
                "kafka.starter.bootstrap-servers=${spring.embedded.kafka.brokers}",
                "kafka.starter.consumer.retry.max-attempts=2",
                "kafka.starter.consumer.retry.backoff.initial-interval=50ms"
        }
)
@EmbeddedKafka(
        partitions = 3,
        topics = {
                "orders.sync",
                "orders.async",
                "orders.listener",
                "orders.dynamic",
                "orders.dlt-test",
                "orders.dlt-test.dlt",
                "orders.poll"
        }
)
class KafkaStarterEmbeddedIntegrationTest {

    @Autowired
    private KafkaClient kafkaClient;

    @Autowired
    private KafkaTemplate<Object, Object> kafkaTemplate;

    @Autowired
    private TestApp app;

    @Test
    void producesAndConsumesSyncAndAsyncWithZeroManualSerializationConfig() throws Exception {
        OrderEvent syncEvent = new OrderEvent("ord-1", 49.99);
        PublishResult<String, OrderEvent> syncResult = kafkaClient.produce("orders.sync", 1, "ord-1", syncEvent);
        assertThat(syncResult.topic()).isEqualTo("orders.sync");
        assertThat(syncResult.partition()).isEqualTo(1);
        assertThat(syncResult.correlationId()).isNotBlank();
        assertThat(app.syncLatch.await(15, TimeUnit.SECONDS)).isTrue();
        assertThat(app.syncReceived).containsExactly(syncEvent);
        assertThat(app.syncCorrelationIds).allMatch(id -> id != null && !id.isBlank());
        OrderEvent asyncEvent = new OrderEvent("ord-2", 99.50);
        CompletableFuture<PublishResult<String, OrderEvent>> asyncFuture =
                kafkaClient.produceAsync("orders.async", "ord-2", asyncEvent);
        PublishResult<String, OrderEvent> asyncResult = asyncFuture.get(15, TimeUnit.SECONDS);
        assertThat(asyncResult.topic()).isEqualTo("orders.async");
        assertThat(app.asyncLatch.await(15, TimeUnit.SECONDS)).isTrue();
        assertThat(app.asyncReceived).containsExactly(asyncEvent);
        assertThat(app.asyncRanOnVirtualThread).isTrue();
    }

    @Test
    void standardKafkaTemplateAndKafkaListenerWorkOutOfTheBox() throws Exception {
        OrderEvent event = new OrderEvent("ord-3", 150.00);
        kafkaTemplate.send("orders.listener", "ord-3", event).get(15, TimeUnit.SECONDS);
        assertThat(app.listenerLatch.await(15, TimeUnit.SECONDS)).isTrue();
        assertThat(app.listenerReceived).containsExactly(event);
    }

    @Test
    void programmaticKafkaClientConsumeAsyncAndPollOnceAsyncWork() throws Exception {
        CountDownLatch dynamicLatch = new CountDownLatch(1);
        List<OrderEvent> dynamicEvents = new CopyOnWriteArrayList<>();
        try (ConsumerSubscription subscription = kafkaClient.<String, OrderEvent>consumeAsync(
                "orders.dynamic", null,
                "dynamic-poll-group", OrderEvent.class,
                ctx -> CompletableFuture.runAsync(() -> {
                    dynamicEvents.add(ctx.payload());
                    dynamicLatch.countDown();
                })
        )) {
            assertThat(subscription.isRunning()).isTrue();
            OrderEvent event = new OrderEvent("ord-4", 12.34);
            kafkaClient.produceAsync("orders.dynamic", "ord-4", event).get(15, TimeUnit.SECONDS);
            assertThat(dynamicLatch.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(dynamicEvents).containsExactly(event);
        }
    }

    @Test
    void nonRetryableFailureRoutesDirectlyToDlt() throws Exception {
        OrderEvent badEvent = new OrderEvent("bad-order", -1.0);
        kafkaClient.produce("orders.dlt-test", "bad-order", badEvent);
        assertThat(app.dltLatch.await(15, TimeUnit.SECONDS)).isTrue();
        assertThat(app.dltReceived).containsExactly(badEvent);
    }

    @Test
    void pollOnceAsyncRetrievesRecordOnVirtualThread() throws Exception {
        OrderEvent event = new OrderEvent("ord-5", 77.77);
        kafkaClient.produce("orders.poll", "ord-5", event);
        var polled = kafkaClient.pollOnceAsync("orders.poll", "oneshot-group", OrderEvent.class, Duration.ofSeconds(15))
                .get(20, TimeUnit.SECONDS);
        assertThat(polled).isPresent();
        assertThat(polled.get().payload()).isEqualTo(event);
    }

    public record OrderEvent(String orderId, double amount) {
    }

    @SpringBootApplication
    static class TestApp {

        final CountDownLatch syncLatch = new CountDownLatch(1);
        final CountDownLatch asyncLatch = new CountDownLatch(1);
        final CountDownLatch listenerLatch = new CountDownLatch(1);
        final CountDownLatch dltLatch = new CountDownLatch(1);

        final List<OrderEvent> syncReceived = new CopyOnWriteArrayList<>();
        final List<String> syncCorrelationIds = new CopyOnWriteArrayList<>();
        final List<OrderEvent> asyncReceived = new CopyOnWriteArrayList<>();
        final List<OrderEvent> listenerReceived = new CopyOnWriteArrayList<>();
        final List<OrderEvent> dltReceived = new CopyOnWriteArrayList<>();
        volatile boolean asyncRanOnVirtualThread = false;

        @Bean
        TopicMessageHandler<String, OrderEvent> syncOrderHandler() {
            return new TopicMessageHandler<>() {
                @Override
                public String topic() {
                    return "orders.sync";
                }

                @Override
                public Class<OrderEvent> payloadType() {
                    return OrderEvent.class;
                }

                @Override
                public void handle(MessageContext<String, OrderEvent> context) {
                    syncReceived.add(context.payload());
                    syncCorrelationIds.add(context.correlationId());
                    syncLatch.countDown();
                }
            };
        }

        @Bean
        AsyncTopicMessageHandler<String, OrderEvent> asyncOrderHandler() {
            return new AsyncTopicMessageHandler<>() {

                @Override
                public String topic() {
                    return "orders.async";
                }

                @Override
                public Class<OrderEvent> payloadType() {
                    return OrderEvent.class;
                }

                @Override
                public CompletableFuture<Void> handleAsync(MessageContext<String, OrderEvent> context) {
                    asyncRanOnVirtualThread = Thread.currentThread().isVirtual();
                    return CompletableFuture.runAsync(() -> {
                        asyncReceived.add(context.payload());
                        asyncLatch.countDown();
                    });
                }
            };
        }

        @Bean
        TopicMessageHandler<String, OrderEvent> failingOrderHandler() {
            return new TopicMessageHandler<>() {

                @Override
                public String topic() {
                    return "orders.dlt-test";
                }

                @Override
                public Class<OrderEvent> payloadType() {
                    return OrderEvent.class;
                }

                @Override
                public void handle(MessageContext<String, OrderEvent> context) {
                    throw new NonRetryableKafkaException("Invalid order amount");
                }
            };
        }

        @Bean
        TopicMessageHandler<String, OrderEvent> dltOrderHandler() {
            return new TopicMessageHandler<>() {

                @Override
                public String topic() {
                    return "orders.dlt-test.dlt";
                }

                @Override
                public Class<OrderEvent> payloadType() {
                    return OrderEvent.class;
                }

                @Override
                public void handle(MessageContext<String, OrderEvent> context) {
                    dltReceived.add(context.payload());
                    dltLatch.countDown();
                }
            };
        }

        @KafkaListener(topics = "orders.listener", groupId = "listener-test-group")
        void onOrderEvent(OrderEvent event) {
            listenerReceived.add(event);
            listenerLatch.countDown();
        }
    }
}
