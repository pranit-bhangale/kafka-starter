package kafka.consumer.error;

import org.springframework.kafka.listener.ConsumerRecordRecoverer;

/**
 * Provides the {@link ConsumerRecordRecoverer} used once consumer retries are exhausted.
 */
@FunctionalInterface
public interface KafkaDeadLetterRecovererProvider {

    ConsumerRecordRecoverer getRecoverer();
}
