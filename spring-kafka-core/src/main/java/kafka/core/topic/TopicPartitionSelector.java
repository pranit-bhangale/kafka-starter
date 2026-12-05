package kafka.core.topic;

import kafka.core.model.MessageEnvelope;
import org.jspecify.annotations.Nullable;

/**
 * Strategy for choosing an explicit target partition for outbound messages.
 *
 * @param <K> key type
 * @param <V> payload type
 */
@FunctionalInterface
public interface TopicPartitionSelector<K, V> {

    @Nullable Integer selectPartition(String physicalTopic, MessageEnvelope<K, V> envelope);
}
