package kafka.consumer;

import kafka.consumer.error.DefaultBackOffFactory;
import kafka.consumer.error.DefaultDeadLetterDestinationResolver;
import kafka.consumer.error.DefaultExceptionClassifier;
import kafka.consumer.error.DefaultKafkaErrorHandlerFactory;
import kafka.consumer.error.KafkaFailureListener;
import kafka.consumer.handler.AsyncTopicMessageHandler;
import kafka.consumer.handler.TopicBatchMessageHandler;
import kafka.consumer.handler.TopicMessageHandler;
import kafka.consumer.listener.KafkaMessageConsumer;
import kafka.consumer.listener.TopicHandlerRegistrar;
import kafka.core.client.ConsumerSubscription;
import kafka.core.exception.NonRetryableKafkaException;
import kafka.core.model.TopicDefinition;
import kafka.core.topic.DefaultTopicCatalog;
import kafka.core.topic.DefaultTopicNameResolver;
import kafka.core.topic.TopicProvisioner;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ConsumerModuleUnitTest {

    @Test
    void classifiesNonRetryableExceptionsAndNestedCauses() {
        DefaultExceptionClassifier classifier = new DefaultExceptionClassifier(List.of(IllegalStateException.class));
        assertThat(classifier.isRetryable(new NonRetryableKafkaException("bad"))).isFalse();
        assertThat(classifier.isRetryable(new RuntimeException(new IllegalArgumentException("nested")))).isFalse();
        assertThat(classifier.isRetryable(new DeserializationException("bad json", new byte[0], false, null))).isFalse();
        assertThat(classifier.isRetryable(new IllegalStateException("custom"))).isFalse();
        assertThat(classifier.isRetryable(new RuntimeException("transient"))).isTrue();
    }

    @Test
    void buildsExponentialAndFixedBackOffPolicies() {
        DefaultBackOffFactory expFactory = new DefaultBackOffFactory(
                DefaultBackOffFactory.Strategy.EXPONENTIAL, 4, Duration.ofMillis(500), 2.0, Duration.ofSeconds(10), 0.2);
        assertThat(expFactory.create()).isInstanceOf(ExponentialBackOffWithMaxRetries.class);
        DefaultBackOffFactory fixedFactory = new DefaultBackOffFactory(
                DefaultBackOffFactory.Strategy.FIXED, 3, Duration.ofMillis(200), 2.0, Duration.ofSeconds(5), 0.0);
        assertThat(fixedFactory.create()).isInstanceOf(FixedBackOff.class);
    }

    @Test
    void resolvesDeadLetterDestinationWithModuloPartitioning() {
        DefaultTopicCatalog catalog = new DefaultTopicCatalog(List.of(
                TopicDefinition.builder("orders.v1").partitions(6).dltPartitions(2).build()
        ));
        DefaultDeadLetterDestinationResolver resolver =
                new DefaultDeadLetterDestinationResolver(catalog, new DefaultTopicNameResolver(catalog), ".dlt");
        TopicPartition target = resolver.resolve(new ConsumerRecord<>("orders.v1", 5, 0L, "k", "v"), new RuntimeException());
        assertThat(target.topic()).isEqualTo("orders.v1.dlt");
        assertThat(target.partition()).isEqualTo(1);
    }

    @Test
    void createsErrorHandlerAndRegistersHandlersInTopicHandlerRegistrar() {
        KafkaFailureListener failureListener = mock(KafkaFailureListener.class);
        DefaultKafkaErrorHandlerFactory errorHandlerFactory = new DefaultKafkaErrorHandlerFactory(
                true, new DefaultBackOffFactory(
                DefaultBackOffFactory.Strategy.FIXED, 2, Duration.ofMillis(10), 1.0, Duration.ofSeconds(1), 0.0),
                new DefaultExceptionClassifier(List.of()), null, List.of(failureListener)
        );
        assertThat(errorHandlerFactory.create()).isInstanceOf(DefaultErrorHandler.class);

        @SuppressWarnings("unchecked")
        KafkaMessageConsumer<String, String> messageConsumer = mock(KafkaMessageConsumer.class);
        ConsumerSubscription sub = mock(ConsumerSubscription.class);
        when(messageConsumer.consume(any(), any(), any(), any(), any(), any())).thenReturn(sub);
        when(messageConsumer.consumeAsync(any(), any(), any(), any(), any(), any())).thenReturn(sub);
        when(messageConsumer.consumeBatch(any(), any(), any(), any(), any())).thenReturn(sub);
        TopicProvisioner provisioner = mock(TopicProvisioner.class);
        TopicMessageHandler<String, String> syncHandler = new TopicMessageHandler<>() {
            @Override
            public String topic() {
                return "orders";
            }

            @Override
            public int partitions() {
                return 4;
            }

            @Override
            public void handle(kafka.core.model.MessageContext<String, String> context) {
            }
        };
        AsyncTopicMessageHandler<String, String> asyncHandler = new AsyncTopicMessageHandler<>() {
            @Override
            public String topic() {
                return "payments";
            }

            @Override
            public CompletableFuture<Void> handleAsync(kafka.core.model.MessageContext<String, String> context) {
                return CompletableFuture.completedFuture(null);
            }
        };
        TopicBatchMessageHandler<String, String> batchHandler = new TopicBatchMessageHandler<>() {
            @Override
            public String topic() {
                return "audit";
            }

            @Override
            public void handle(kafka.core.model.BatchMessageContext<String, String> context) {
            }
        };

        TopicHandlerRegistrar<String, String> registrar = new TopicHandlerRegistrar<>(
                messageConsumer,
                new DefaultTopicNameResolver(new DefaultTopicCatalog()),
                provisioner,
                List.of(syncHandler),
                List.of(asyncHandler),
                List.of(batchHandler)
        );
        registrar.afterSingletonsInstantiated();
        verify(provisioner).ensureTopic("orders", 4);
        assertThat(registrar.getSubscriptions()).hasSize(3);
        registrar.destroy();
    }
}
