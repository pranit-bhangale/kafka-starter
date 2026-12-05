package kafka.consumer.error;

import org.springframework.util.backoff.BackOff;

/**
 * Factory creating Spring {@link BackOff} policies for consumer retries.
 */
@FunctionalInterface
public interface BackOffFactory {

    BackOff create();
}
