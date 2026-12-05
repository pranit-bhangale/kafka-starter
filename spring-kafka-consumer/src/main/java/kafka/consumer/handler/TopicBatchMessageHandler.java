package kafka.consumer.handler;

import kafka.core.model.BatchMessageContext;
import org.jspecify.annotations.Nullable;

/**
 * Declarative batch Kafka consumer handler receiving records in batches.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public interface TopicBatchMessageHandler<K, V> {

    String topic();

    default int partitions() {
        return 0;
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

    void handle(BatchMessageContext<K, V> context);
}
