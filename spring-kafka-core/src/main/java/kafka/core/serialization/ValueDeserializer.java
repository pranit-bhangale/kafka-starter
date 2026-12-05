package kafka.core.serialization;

import org.apache.kafka.common.serialization.Deserializer;

/**
 * Functional SPI for custom Kafka value deserialization.
 */
@FunctionalInterface
public interface ValueDeserializer<V> extends Deserializer<V> {
}
