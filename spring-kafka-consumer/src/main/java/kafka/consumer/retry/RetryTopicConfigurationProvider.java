package kafka.consumer.retry;

import org.jspecify.annotations.Nullable;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;

/**
 * Provides an optional non-blocking {@link RetryTopicConfiguration} when non-blocking retries are enabled.
 */
@FunctionalInterface
public interface RetryTopicConfigurationProvider {

    @Nullable RetryTopicConfiguration getConfiguration();
}
