package kafka.core.serialization;

import org.apache.kafka.common.serialization.Serializer;

/**
 * Functional SPI for custom Kafka value serialization.
 */
@FunctionalInterface
public interface ValueSerializer<V> extends Serializer<V> {
}
