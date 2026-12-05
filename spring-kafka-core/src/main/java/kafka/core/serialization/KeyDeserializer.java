package kafka.core.serialization;

import org.apache.kafka.common.serialization.Deserializer;

/**
 * Functional SPI for custom Kafka key deserialization.
 */
@FunctionalInterface
public interface KeyDeserializer<K> extends Deserializer<K> {
}
