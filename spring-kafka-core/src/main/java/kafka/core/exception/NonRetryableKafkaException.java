package kafka.core.exception;

public class NonRetryableKafkaException extends KafkaStarterException {

    public NonRetryableKafkaException(String message) {
        super(message);
    }

    public NonRetryableKafkaException(String message, Throwable cause) {
        super(message, cause);
    }
}
