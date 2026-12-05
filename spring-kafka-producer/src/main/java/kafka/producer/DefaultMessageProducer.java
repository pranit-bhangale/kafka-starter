package kafka.producer;

import kafka.core.exception.KafkaPublishException;
import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import kafka.core.model.StarterHeaders;
import kafka.core.topic.TopicProvisioner;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class DefaultMessageProducer<K, V> implements MessageProducer<K, V> {

    private static final Duration DEFAULT_SYNC_TIMEOUT = Duration.ofSeconds(30);

    private final KafkaTemplate<K, V> kafkaTemplate;
    private final ProducerFactory<K, V> recordFactory;
    private final ProducerInterceptorChain<K, V> interceptorChain;
    private final ProducerFailureHandler<K, V> failureHandler;
    private final @Nullable TopicProvisioner topicProvisioner;
    private final Duration defaultTimeout;

    public DefaultMessageProducer(
            KafkaTemplate<K, V> kafkaTemplate,
            ProducerFactory<K, V> recordFactory,
            ProducerInterceptorChain<K, V> interceptorChain,
            ProducerFailureHandler<K, V> failureHandler,
            @Nullable TopicProvisioner topicProvisioner,
            @Nullable Duration defaultTimeout
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.recordFactory = recordFactory;
        this.interceptorChain = interceptorChain;
        this.failureHandler = failureHandler;
        this.topicProvisioner = topicProvisioner;
        this.defaultTimeout = defaultTimeout != null ? defaultTimeout : DEFAULT_SYNC_TIMEOUT;
    }

    @Override
    public CompletableFuture<PublishResult<K, V>> sendAsync(MessageEnvelope<K, V> envelope) {
        MessageEnvelope<K, V> effectiveEnvelope = interceptorChain.applyBeforeSend(envelope);
        ProducerRecord<K, V> record = recordFactory.create(effectiveEnvelope);
        if (topicProvisioner != null && effectiveEnvelope.partition() != null) {
            topicProvisioner.ensureTopic(record.topic(), effectiveEnvelope.partition() + 1);
        }
        try {
            return kafkaTemplate.send(record)
                    .handle((sendResult, throwable) -> {
                        if (throwable != null) {
                            Throwable root = unwrap(throwable);
                            interceptorChain.notifyFailure(record, root);
                            failureHandler.handleFailure(effectiveEnvelope, record, root);
                            throw new CompletionException(new KafkaPublishException(record.topic(), record.key(),
                                    "Failed to publish message to topic '" + record.topic() + "'", root));
                        }
                        PublishResult<K, V> result = toPublishResult(effectiveEnvelope, record, sendResult);
                        interceptorChain.notifySuccess(record, result);
                        return result;
                    });
        } catch (RuntimeException ex) {
            interceptorChain.notifyFailure(record, ex);
            failureHandler.handleFailure(effectiveEnvelope, record, ex);
            return CompletableFuture.failedFuture(new KafkaPublishException(record.topic(), record.key(),
                    "Failed to publish message to topic '" + record.topic() + "'", ex));
        }
    }

    @Override
    public PublishResult<K, V> send(MessageEnvelope<K, V> envelope) {
        return send(envelope, defaultTimeout);
    }

    @Override
    public PublishResult<K, V> send(MessageEnvelope<K, V> envelope, Duration timeout) {
        Duration effectiveTimeout = timeout != null ? timeout : defaultTimeout;
        try {
            return sendAsync(envelope).get(effectiveTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new KafkaPublishException(envelope.topic(), envelope.key(),
                    "Interrupted while publishing message to topic '" + envelope.topic() + "'", ex);
        } catch (TimeoutException ex) {
            throw new KafkaPublishException(envelope.topic(), envelope.key(),
                    "Timed out after " + effectiveTimeout + " publishing to topic '" + envelope.topic() + "'", ex);
        } catch (ExecutionException ex) {
            Throwable cause = unwrap(ex);
            if (cause instanceof KafkaPublishException publishException) {
                throw publishException;
            }
            throw new KafkaPublishException(envelope.topic(), envelope.key(),
                    "Failed to publish message to topic '" + envelope.topic() + "'", cause);
        }
    }

    @Override
    public CompletableFuture<List<PublishResult<K, V>>> sendBatchAsync(List<MessageEnvelope<K, V>> envelopes) {
        if (envelopes == null || envelopes.isEmpty()) {
            return CompletableFuture.completedFuture(List.of());
        }
        List<CompletableFuture<PublishResult<K, V>>> futures = envelopes.stream()
                .map(this::sendAsync)
                .toList();
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> futures.stream().map(CompletableFuture::join).toList());
    }

    private PublishResult<K, V> toPublishResult(
            MessageEnvelope<K, V> envelope,
            ProducerRecord<K, V> record,
            SendResult<K, V> sendResult
    ) {
        RecordMetadata metadata = sendResult.getRecordMetadata();
        String correlationId = extractHeader(record, StarterHeaders.CORRELATION_ID, envelope.correlationId());
        return PublishResult.<K, V>builder()
                .topic(metadata.topic())
                .partition(metadata.partition())
                .offset(metadata.offset())
                .timestamp(Instant.ofEpochMilli(metadata.timestamp()))
                .key(record.key())
                .payload(record.value())
                .correlationId(correlationId)
                .build();
    }

    private @Nullable String extractHeader(ProducerRecord<K, V> record, String name, @Nullable String fallback) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            return fallback;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
