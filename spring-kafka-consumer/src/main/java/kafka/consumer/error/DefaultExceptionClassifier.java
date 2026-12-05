package kafka.consumer.error;

import kafka.core.exception.NonRetryableKafkaException;
import org.springframework.kafka.support.serializer.DeserializationException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Default {@link ExceptionClassifier} treating deserialization errors,
 * {@link IllegalArgumentException}, and {@link NonRetryableKafkaException} as non-retryable.
 */
public class DefaultExceptionClassifier implements ExceptionClassifier {

    private final List<Class<? extends Exception>> nonRetryable;

    public DefaultExceptionClassifier(List<Class<? extends Exception>> additionalNonRetryable) {
        List<Class<? extends Exception>> list = new ArrayList<>();
        list.add(NonRetryableKafkaException.class);
        list.add(IllegalArgumentException.class);
        list.add(DeserializationException.class);
        if (additionalNonRetryable != null) list.addAll(additionalNonRetryable);
        this.nonRetryable = Collections.unmodifiableList(list);
    }

    @Override
    public boolean isRetryable(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            for (Class<? extends Exception> type : nonRetryable) {
                if (type.isInstance(current)) return false;
            }
            current = current.getCause();
        }
        return true;
    }

    @Override
    public List<Class<? extends Exception>> nonRetryableExceptions() {
        return nonRetryable;
    }
}
