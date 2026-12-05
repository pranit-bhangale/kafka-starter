package kafka.consumer.interceptor;

import kafka.core.model.MessageContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Interceptor hook invoked around inbound Kafka record processing.
 */
public interface KafkaConsumerInterceptor<K, V> {

    default ConsumerRecord<K, V> beforeIntercept(ConsumerRecord<K, V> record) {
        return record;
    }

    default void beforeHandle(MessageContext<K, V> context) {
    }

    default void afterHandle(MessageContext<K, V> context) {
    }

    default void onError(ConsumerRecord<K, V> record, Exception exception) {
    }
}
