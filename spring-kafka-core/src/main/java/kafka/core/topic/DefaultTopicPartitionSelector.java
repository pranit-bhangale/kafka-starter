package kafka.core.topic;

import kafka.core.model.MessageEnvelope;
import org.jspecify.annotations.Nullable;

/**
 * Default {@link TopicPartitionSelector} honoring explicit partitions on {@link MessageEnvelope}
 * and returning {@code null} otherwise so Kafka's sticky partitioner handles key/round-robin routing.
 */
public class DefaultTopicPartitionSelector<K, V> implements TopicPartitionSelector<K, V> {

    @Override
    public @Nullable Integer selectPartition(String physicalTopic, MessageEnvelope<K, V> envelope) {
        return envelope.partition();
    }
}
