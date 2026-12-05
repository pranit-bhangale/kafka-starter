package kafka.consumer.handler;

import kafka.core.model.MessageContext;
import org.jspecify.annotations.Nullable;

/**
 * Declarative zero-boilerplate Kafka consumer handler.
 * Clients register a Spring bean implementing this interface and only specify {@link #topic()}
 * (and optionally {@link #partitions()} / {@link #groupId()}); all listener container,
 * deserialization, retry, virtual-thread, and DLT infrastructure is auto-wired.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public interface TopicMessageHandler<K, V> {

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

    void handle(MessageContext<K, V> context);
}
