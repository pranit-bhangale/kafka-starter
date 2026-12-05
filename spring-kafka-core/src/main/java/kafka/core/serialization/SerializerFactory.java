package kafka.core.serialization;

import kafka.core.model.SerializationFormat;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Factory creating Kafka key and value {@link Serializer} instances for a {@link SerializationFormat}.
 */
public interface SerializerFactory {

    <K> Serializer<K> createKeySerializer(SerializationFormat format);
    
    default Serializer<Object> createDltValueSerializer(SerializationFormat format) {
        return createValueSerializer(format);
    }

    <V> Serializer<V> createValueSerializer(SerializationFormat format);
}
