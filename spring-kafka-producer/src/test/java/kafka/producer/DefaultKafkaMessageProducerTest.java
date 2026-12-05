package kafka.producer;

import kafka.core.exception.KafkaPublishException;
import kafka.core.metadata.DefaultHeaderEnricher;
import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import kafka.core.topic.DefaultTopicCatalog;
import kafka.core.topic.DefaultTopicNameResolver;
import kafka.core.topic.DefaultTopicPartitionSelector;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DefaultKafkaMessageProducerTest {

    @Test
    @SuppressWarnings("unchecked")
    void sendsSyncAsyncAndBatchWithInterceptorsAndHeaders() throws Exception {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<String, String> rec = invocation.getArgument(0);
            int partition = rec.partition() != null ? rec.partition() : 0;
            RecordMetadata metadata = new RecordMetadata(
                    new TopicPartition(rec.topic(), partition),
                    10L, 0, rec.timestamp(), 1, 5
            );
            return CompletableFuture.completedFuture(new SendResult<>(rec, metadata));
        });

        AtomicBoolean interceptorSuccess = new AtomicBoolean(false);
        ProducerInterceptor<String, String> interceptor = new ProducerInterceptor<>() {
            @Override
            public MessageEnvelope<String, String> beforeSend(MessageEnvelope<String, String> envelope) {
                return envelope.toBuilder().header("X-Intercepted", "yes").build();
            }

            @Override
            public void onSuccess(ProducerRecord<String, String> record, PublishResult<String, String> result) {
                interceptorSuccess.set(record.headers().lastHeader("X-Intercepted") != null);
            }
        };

        DefaultMessageProducer<String, String> producer = new DefaultMessageProducer<>(
                template, new DefaultProducerFactory<>(
                new DefaultTopicNameResolver(new DefaultTopicCatalog()),
                new DefaultTopicPartitionSelector<>(),
                new DefaultHeaderEnricher<>("test-svc", () -> "corr-1")),
                new ProducerInterceptorChain<>(List.of(interceptor)),
                new LoggingFailureHandler<>(),
                null,
                Duration.ofSeconds(5));
        PublishResult<String, String> syncResult = producer.produce("orders", 2, "k1", "v1");
        assertThat(syncResult.topic()).isEqualTo("orders");
        assertThat(syncResult.partition()).isEqualTo(2);
        assertThat(syncResult.correlationId()).isEqualTo("corr-1");
        assertThat(interceptorSuccess).isTrue();
        List<PublishResult<String, String>> batch = producer.sendBatchAsync(List.of(
                MessageEnvelope.of("orders", "k2", "v2"),
                MessageEnvelope.of("orders", "k3", "v3"))).get();
        assertThat(batch).hasSize(2);
    }

    @Test
    @SuppressWarnings("unchecked")
    void invokesFailureHandlerAndThrowsKafkaPublishExceptionOnBrokerFailure() {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));
        ProducerFailureHandler<String, String> failureHandler = mock(ProducerFailureHandler.class);
        DefaultMessageProducer<String, String> producer = new DefaultMessageProducer<>(
                template, new DefaultProducerFactory<>(
                new DefaultTopicNameResolver(new DefaultTopicCatalog()),
                new DefaultTopicPartitionSelector<>(),
                new DefaultHeaderEnricher<>("test-svc", () -> "corr-err")),
                new ProducerInterceptorChain<>(List.of()),
                failureHandler, null, Duration.ofSeconds(5));
        assertThatThrownBy(() -> producer.produce("orders", "k-fail", "payload"))
                .isInstanceOf(KafkaPublishException.class)
                .hasMessageContaining("orders");
        verify(failureHandler).handleFailure(any(), any(), any());
    }
}
