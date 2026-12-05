package kafka.producer;

import kafka.core.model.MessageEnvelope;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Strategy invoked when publishing a message to Kafka fails.
 */
@FunctionalInterface
public interface ProducerFailureHandler<K, V> {

    void handleFailure(MessageEnvelope<K, V> envelope, ProducerRecord<K, V> record, Throwable cause);
}
