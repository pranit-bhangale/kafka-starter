package kafka.core.serialization;

import kafka.core.exception.TopicConfigurationException;
import kafka.core.model.SerializationFormat;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import tools.jackson.databind.json.JsonMapper;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Default {@link SerializerFactory} using {@link StringSerializer}, Jackson 3
 * {@link JacksonJsonSerializer}, {@link ByteArraySerializer}, or client-provided custom serializers.
 */
public class KafkaSerializerFactory implements SerializerFactory {

    private final JsonMapper jsonMapper;
    private final boolean addTypeHeaders;
    private final @Nullable KeySerializer<?> customKeySerializer;
    private final @Nullable ValueSerializer<?> customValueSerializer;

    public KafkaSerializerFactory(
            @Nullable JsonMapper jsonMapper,
            boolean addTypeHeaders,
            @Nullable KeySerializer<?> customKeySerializer,
            @Nullable ValueSerializer<?> customValueSerializer
    ) {
        this.jsonMapper = jsonMapper != null ? jsonMapper : JsonMapper.builder().build();
        this.addTypeHeaders = addTypeHeaders;
        this.customKeySerializer = customKeySerializer;
        this.customValueSerializer = customValueSerializer;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <K> Serializer<K> createKeySerializer(SerializationFormat format) {
        SerializationFormat effective = format == null ? SerializationFormat.STRING : format;
        return switch (effective) {
            case STRING -> (Serializer<K>) new StringSerializer();
            case BYTE_ARRAY -> (Serializer<K>) new ByteArraySerializer();
            case JSON -> createJsonSerializer(true);
            case CUSTOM -> {
                if (customKeySerializer == null) {
                    throw new TopicConfigurationException("CUSTOM key serialization selected, but no KafkaKeySerializer bean is registered");
                }
                yield (Serializer<K>) customKeySerializer;
            }
        };
    }

    @Override
    public Serializer<Object> createDltValueSerializer(SerializationFormat format) {
        Serializer<Object> fallbackSerializer = createValueSerializer(format);
        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(String.class, new StringSerializer());
        delegates.put(Object.class, fallbackSerializer);
        return new DelegatingByTypeSerializer(delegates, true);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <V> Serializer<V> createValueSerializer(SerializationFormat format) {
        SerializationFormat effective = format == null ? SerializationFormat.JSON : format;
        return switch (effective) {
            case STRING -> (Serializer<V>) new StringSerializer();
            case BYTE_ARRAY -> (Serializer<V>) new ByteArraySerializer();
            case JSON -> createJsonSerializer(false);
            case CUSTOM -> {
                if (customValueSerializer == null) {
                    throw new TopicConfigurationException("CUSTOM value serialization selected, but no KafkaValueSerializer bean is registered");
                }
                yield (Serializer<V>) customValueSerializer;
            }
        };
    }

    private <T> JacksonJsonSerializer<T> createJsonSerializer(boolean forKey) {
        JacksonJsonSerializer<T> serializer = new JacksonJsonSerializer<>(jsonMapper);
        serializer.setAddTypeInfo(addTypeHeaders);
        if (forKey) serializer.setUseTypeMapperForKey(true);
        return serializer;
    }
}
