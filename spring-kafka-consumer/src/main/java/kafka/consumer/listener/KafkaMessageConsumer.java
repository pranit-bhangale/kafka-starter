package kafka.consumer.listener;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import kafka.core.client.ConsumerSubscription;
import kafka.core.model.BatchMessageContext;
import kafka.core.model.MessageContext;
import org.jspecify.annotations.Nullable;

/**
 * Programmatic Kafka consumer SPI supporting synchronous, asynchronous
 * ({@link CompletableFuture}), batch, and one-shot virtual-thread consumption.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public interface KafkaMessageConsumer<K, V> {

    ConsumerSubscription consume(
            String topic,
            @Nullable Integer partition,
            @Nullable String groupId,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<MessageContext<K, V>> handler
    );

    ConsumerSubscription consumeAsync(
            String topic,
            @Nullable Integer partition,
            @Nullable String groupId,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<MessageContext<K, V>, CompletableFuture<Void>> asyncHandler
    );

    ConsumerSubscription consumeBatch(
            String topic,
            @Nullable String groupId,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<BatchMessageContext<K, V>> batchHandler
    );

    ConsumerSubscription consumeBatchAsync(
            String topic,
            @Nullable String groupId,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<BatchMessageContext<K, V>, CompletableFuture<Void>> asyncBatchHandler
    );

    Optional<MessageContext<K, V>> pollOnce(
            String topic,
            @Nullable String groupId,
            @Nullable Class<V> payloadType,
            Duration timeout
    );

    CompletableFuture<Optional<MessageContext<K, V>>> pollOnceAsync(
            String topic,
            @Nullable String groupId,
            @Nullable Class<V> payloadType,
            Duration timeout
    );
}
