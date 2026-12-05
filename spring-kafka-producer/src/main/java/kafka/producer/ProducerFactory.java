package kafka.producer;

import kafka.core.model.MessageEnvelope;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Builds Kafka {@link ProducerRecord} instances from {@link MessageEnvelope} values.
 */
@FunctionalInterface
public interface ProducerFactory<K, V> {

    ProducerRecord<K, V> create(MessageEnvelope<K, V> envelope);
}
