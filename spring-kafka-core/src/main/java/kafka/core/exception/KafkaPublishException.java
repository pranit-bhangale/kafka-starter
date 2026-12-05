package kafka.core.exception;

import org.jspecify.annotations.Nullable;

public class KafkaPublishException extends KafkaStarterException {

    private final String topic;
    private final @Nullable Object key;

    public KafkaPublishException(String topic, @Nullable Object key, String message, Throwable cause) {
        super(message, cause);
        this.topic = topic;
        this.key = key;
    }

    public String getTopic() {
        return topic;
    }

    public @Nullable Object getKey() {
        return key;
    }
}
