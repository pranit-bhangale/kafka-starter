package kafka.consumer.error;

import java.util.List;

/**
 * Classifies exceptions thrown during record processing as retryable or non-retryable.
 */
public interface ExceptionClassifier {

    boolean isRetryable(Throwable throwable);

    List<Class<? extends Exception>> nonRetryableExceptions();
}
