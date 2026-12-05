package kafka.producer;

import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Interceptor hook invoked around outbound Kafka message publishing.
 */
public interface ProducerInterceptor<K, V> {

    default MessageEnvelope<K, V> beforeSend(MessageEnvelope<K, V> envelope) {
        return envelope;
    }

    default void onSuccess(ProducerRecord<K, V> record, PublishResult<K, V> result) {
    }

    default void onFailure(ProducerRecord<K, V> record, Throwable cause) {
    }
}
