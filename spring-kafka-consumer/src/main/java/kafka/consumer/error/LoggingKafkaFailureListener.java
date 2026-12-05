package kafka.consumer.error;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default {@link KafkaFailureListener} logging structured retry and recovery diagnostics.
 */
public class LoggingKafkaFailureListener implements KafkaFailureListener {

    private static final Logger log = LoggerFactory.getLogger(LoggingKafkaFailureListener.class);

    @Override
    public void onFailure(ConsumerRecord<?, ?> record, Exception exception, int attempt) {
        log.warn("Kafka consumer delivery failed on attempt: [{}] topic: ['{}'] partition: [{}] offset: [{}] : {}",
                attempt, record.topic(), record.partition(), record.offset(), exception.getMessage());
    }

    @Override
    public void onRecovered(ConsumerRecord<?, ?> record, Exception exception) {
        log.error("Kafka record exhausted retries and was recovered/routed to DLT: topic: ['{}'] partition: [{}] offset: [{}] : {}",
                record.topic(), record.partition(), record.offset(), exception.getMessage());
    }
}
