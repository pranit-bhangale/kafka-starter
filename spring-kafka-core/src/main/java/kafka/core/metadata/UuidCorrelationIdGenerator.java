package kafka.core.metadata;

import java.time.Instant;
import java.util.UUID;

/**
 * Default {@link CorrelationIdGenerator} implementation that generates
 * unique correlation IDs using the current UTC timestamp and a random UUID suffix.
 */
public class UuidCorrelationIdGenerator implements CorrelationIdGenerator {

    @Override
    public String generate() {
        return "CORR-" +
                Instant.now().toEpochMilli() +
                "-"
                + UUID.randomUUID().toString().substring(0, 8);
    }
}
