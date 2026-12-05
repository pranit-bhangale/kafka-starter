package kafka.consumer.error;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/**
 * Resolves the dead-letter {@link TopicPartition} for a failed consumer record.
 */
@FunctionalInterface
public interface DeadLetterDestinationResolver {

    TopicPartition resolve(ConsumerRecord<?, ?> record, Exception exception);
}
