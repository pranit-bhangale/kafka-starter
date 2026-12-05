package kafka.consumer.handler;

import java.util.concurrent.CompletableFuture;
import kafka.core.model.MessageContext;
import org.jspecify.annotations.Nullable;

/**
 * Asynchronous {@link CompletableFuture}-based declarative Kafka consumer handler.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public interface AsyncTopicMessageHandler<K, V> {

    String topic();

    default int partitions() {
        return 0;
    }

    default @Nullable Integer partition() {
        return null;
    }

    default @Nullable String groupId() {
        return null;
    }

    default @Nullable Integer concurrency() {
        return null;
    }

    default @Nullable Class<V> payloadType() {
        return null;
    }

    CompletableFuture<Void> handleAsync(MessageContext<K, V> context);
}
