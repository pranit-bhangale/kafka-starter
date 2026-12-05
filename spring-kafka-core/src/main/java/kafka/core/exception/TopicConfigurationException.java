package kafka.core.exception;

public class TopicConfigurationException extends KafkaStarterException {

    public TopicConfigurationException(String message) {
        super(message);
    }

    public TopicConfigurationException(String message, Throwable cause) {
        super(message, cause);
    }
}
