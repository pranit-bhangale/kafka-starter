package kafka.consumer.retry;

import kafka.consumer.error.ExceptionClassifier;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;

import java.time.Duration;

/**
 * Default {@link RetryTopicConfigurationProvider} building non-blocking retry topics when enabled.
 */
public class DefaultRetryTopicConfigurationProvider implements RetryTopicConfigurationProvider {

    private final boolean enabled;
    private final KafkaOperations<?, ?> kafkaOperations;
    private final ExceptionClassifier exceptionClassifier;
    private final int maxAttempts;
    private final Duration initialInterval;
    private final double multiplier;
    private final Duration maxInterval;
    private final String dltSuffix;

    public DefaultRetryTopicConfigurationProvider(
            boolean enabled, KafkaOperations<?, ?> kafkaOperations,
            ExceptionClassifier exceptionClassifier, int maxAttempts,
            Duration initialInterval, double multiplier,
            Duration maxInterval, String dltSuffix
    ) {
        this.enabled = enabled;
        this.kafkaOperations = kafkaOperations;
        this.exceptionClassifier = exceptionClassifier;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.initialInterval = initialInterval == null ? Duration.ofSeconds(1) : initialInterval;
        this.multiplier = multiplier < 1.0 ? 2.0 : multiplier;
        this.maxInterval = maxInterval == null ? Duration.ofSeconds(30) : maxInterval;
        this.dltSuffix = (dltSuffix == null || dltSuffix.isBlank()) ? ".dlt" : dltSuffix;
    }

    @Override
    @SuppressWarnings("unchecked")
    public @Nullable RetryTopicConfiguration getConfiguration() {
        if (!enabled) return null;
        RetryTopicConfigurationBuilder builder = RetryTopicConfigurationBuilder.newInstance()
                .maxAttempts(maxAttempts)
                .exponentialBackoff(initialInterval.toMillis(), multiplier, maxInterval.toMillis())
                .dltSuffix(dltSuffix)
                .traversingCauses(true);
        for (Class<? extends Exception> nonRetryable : exceptionClassifier.nonRetryableExceptions()) {
            builder.notRetryOn(nonRetryable);
        }
        return builder.create(kafkaOperations);
    }
}
