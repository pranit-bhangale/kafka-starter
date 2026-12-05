package kafka.consumer.error;

import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;

/**
 * Default {@link BackOffFactory} supporting fixed or exponential backoff with jitter.
 */
public class DefaultBackOffFactory implements BackOffFactory {

    private final Strategy strategy;
    private final int maxAttempts;
    private final Duration initialInterval;
    private final double multiplier;
    private final Duration maxInterval;
    private final double jitter;

    public DefaultBackOffFactory(
            Strategy strategy, int maxAttempts, Duration initialInterval,
            double multiplier, Duration maxInterval, double jitter
    ) {
        this.strategy = strategy == null ? Strategy.EXPONENTIAL : strategy;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.initialInterval = initialInterval == null ? Duration.ofSeconds(1) : initialInterval;
        this.multiplier = multiplier < 1.0 ? 2.0 : multiplier;
        this.maxInterval = maxInterval == null ? Duration.ofSeconds(30) : maxInterval;
        this.jitter = Math.max(0.0, jitter);
    }

    @Override
    public BackOff create() {
        int maxRetries = Math.max(0, maxAttempts - 1);
        if (strategy == Strategy.FIXED) return new FixedBackOff(initialInterval.toMillis(), maxRetries);
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialInterval.toMillis());
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxInterval.toMillis());
        if (jitter > 0) {
            long jitterMs = Math.round(initialInterval.toMillis() * jitter);
            backOff.setJitter(Math.max(1L, jitterMs));
        }
        return backOff;
    }

    public enum Strategy {
        FIXED,
        EXPONENTIAL
    }
}
