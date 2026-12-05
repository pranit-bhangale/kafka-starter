package kafka.consumer.error;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

import java.util.List;

/**
 * Default {@link KafkaErrorHandlerFactory} producing a {@link DefaultErrorHandler} configured with
 * exponential backoff, non-retryable exception classification, failure listeners, and DLT recovery.
 */
public class DefaultKafkaErrorHandlerFactory implements KafkaErrorHandlerFactory {

    private final boolean retryEnabled;
    private final BackOffFactory backOffFactory;
    private final ExceptionClassifier exceptionClassifier;
    private final @Nullable KafkaDeadLetterRecovererProvider recovererProvider;
    private final List<KafkaFailureListener> failureListeners;

    public DefaultKafkaErrorHandlerFactory(
            boolean retryEnabled,
            BackOffFactory backOffFactory,
            ExceptionClassifier exceptionClassifier,
            @Nullable KafkaDeadLetterRecovererProvider recovererProvider,
            List<KafkaFailureListener> failureListeners
    ) {
        this.retryEnabled = retryEnabled;
        this.backOffFactory = backOffFactory;
        this.exceptionClassifier = exceptionClassifier;
        this.recovererProvider = recovererProvider;
        this.failureListeners = failureListeners == null ? List.of() : List.copyOf(failureListeners);
    }

    @Override
    @SuppressWarnings("unchecked")
    public CommonErrorHandler create() {
        BackOff backOff = retryEnabled ? backOffFactory.create() : new FixedBackOff(0L, 0L);
        ConsumerRecordRecoverer recoverer = recovererProvider != null ? recovererProvider.getRecoverer() : null;
        DefaultErrorHandler errorHandler = recoverer != null
                ? new DefaultErrorHandler(recoverer, backOff) : new DefaultErrorHandler(backOff);
        List<Class<? extends Exception>> nonRetryable = exceptionClassifier.nonRetryableExceptions();
        if (!nonRetryable.isEmpty()) errorHandler.addNotRetryableExceptions(nonRetryable.toArray(Class[]::new));
        if (!failureListeners.isEmpty()) {
            errorHandler.setRetryListeners(new RetryListener() {

                @Override
                public void failedDelivery(@NonNull ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                    for (KafkaFailureListener listener : failureListeners) {
                        listener.onFailure(record, ex, deliveryAttempt);
                    }
                }

                @Override
                public void recovered(@NonNull ConsumerRecord<?, ?> record, Exception ex) {
                    for (KafkaFailureListener listener : failureListeners) {
                        listener.onRecovered(record, ex);
                    }
                }
            });
        }
        return errorHandler;
    }
}
