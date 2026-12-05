package kafka.core.metadata;

/**
 * Generates correlation IDs for outbound Kafka messages when none is explicitly provided.
 */
@FunctionalInterface
public interface CorrelationIdGenerator {

    String generate();
}
