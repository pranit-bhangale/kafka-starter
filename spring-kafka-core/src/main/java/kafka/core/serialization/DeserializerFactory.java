package kafka.core.serialization;

import kafka.core.model.SerializationFormat;
import org.apache.kafka.common.serialization.Deserializer;
import org.jspecify.annotations.Nullable;

/**
 * Factory creating Kafka key and value {@link Deserializer} instances for a {@link SerializationFormat}.
 */
public interface DeserializerFactory {

    <K> Deserializer<K> createKeyDeserializer(SerializationFormat format);

    <K> Deserializer<K> createKeyDeserializer(SerializationFormat format, @Nullable Class<K> targetType);

    <V> Deserializer<V> createValueDeserializer(SerializationFormat format);

    <V> Deserializer<V> createValueDeserializer(SerializationFormat format, @Nullable Class<V> targetType);
}
