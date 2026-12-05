package kafka.consumer.error;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Callback notified on consumer delivery failures and dead-letter recovery.
 */
public interface KafkaFailureListener {

    void onFailure(ConsumerRecord<?, ?> record, Exception exception, int attempt);

    default void onRecovered(ConsumerRecord<?, ?> record, Exception exception) {
    }
}
