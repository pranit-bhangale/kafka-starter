package kafka.consumer.error;

import org.springframework.kafka.listener.CommonErrorHandler;

/**
 * Factory creating the Spring Kafka {@link CommonErrorHandler} attached to listener containers.
 */
@FunctionalInterface
public interface KafkaErrorHandlerFactory {

    CommonErrorHandler create();
}
