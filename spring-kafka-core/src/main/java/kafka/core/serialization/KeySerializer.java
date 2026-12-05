package kafka.core.serialization;

import org.apache.kafka.common.serialization.Serializer;

/**
 * Functional SPI for custom Kafka key serialization.
 */
@FunctionalInterface
public interface KeySerializer<K> extends Serializer<K> {
}
