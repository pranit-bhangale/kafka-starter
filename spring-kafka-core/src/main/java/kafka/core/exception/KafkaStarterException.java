package kafka.core.exception;

public class KafkaStarterException extends RuntimeException {

    public KafkaStarterException(String message) {
        super(message);
    }

    public KafkaStarterException(String message, Throwable cause) {
        super(message, cause);
    }
}
