package kafka.core.serialization;

import kafka.core.exception.TopicConfigurationException;
import kafka.core.model.SerializationFormat;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

/**
 * Default {@link DeserializerFactory} wrapping deserializers in {@link ErrorHandlingDeserializer}
 * (when enabled) and defaulting JSON trusted packages to {@code "*"}.
 */
public class DefaultDeserializerFactory implements DeserializerFactory {

    private final JsonMapper jsonMapper;
    private final List<String> trustedPackages;
    private final boolean errorHandlingEnabled;
    private final @Nullable KeyDeserializer<?> customKeyDeserializer;
    private final @Nullable ValueDeserializer<?> customValueDeserializer;

    public DefaultDeserializerFactory(
            @Nullable JsonMapper jsonMapper,
            @Nullable List<String> trustedPackages,
            boolean errorHandlingEnabled,
            @Nullable KeyDeserializer<?> customKeyDeserializer,
            @Nullable ValueDeserializer<?> customValueDeserializer
    ) {
        this.jsonMapper = jsonMapper != null ? jsonMapper : JsonMapper.builder().build();
        this.trustedPackages = (trustedPackages == null || trustedPackages.isEmpty())
                ? List.of("*") : List.copyOf(trustedPackages);
        this.errorHandlingEnabled = errorHandlingEnabled;
        this.customKeyDeserializer = customKeyDeserializer;
        this.customValueDeserializer = customValueDeserializer;
    }

    @Override
    public <K> Deserializer<K> createKeyDeserializer(SerializationFormat format) {
        return createKeyDeserializer(format, null);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <K> Deserializer<K> createKeyDeserializer(SerializationFormat format, @Nullable Class<K> targetType) {
        SerializationFormat effective = format == null ? SerializationFormat.STRING : format;
        Deserializer<K> delegate = switch (effective) {
            case STRING -> (Deserializer<K>) new StringDeserializer();
            case BYTE_ARRAY -> (Deserializer<K>) new ByteArrayDeserializer();
            case JSON -> createJsonDeserializer(targetType, true);
            case CUSTOM -> {
                if (customKeyDeserializer == null) {
                    throw new TopicConfigurationException("CUSTOM key deserialization selected, but no KafkaKeyDeserializer bean is registered");
                }
                yield (Deserializer<K>) customKeyDeserializer;
            }
        };
        return wrapIfEnabled(delegate, true);
    }

    @Override
    public <V> Deserializer<V> createValueDeserializer(SerializationFormat format) {
        return createValueDeserializer(format, null);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <V> Deserializer<V> createValueDeserializer(SerializationFormat format, @Nullable Class<V> targetType) {
        SerializationFormat effective = format == null ? SerializationFormat.JSON : format;
        Deserializer<V> delegate = switch (effective) {
            case STRING -> (Deserializer<V>) new StringDeserializer();
            case BYTE_ARRAY -> (Deserializer<V>) new ByteArrayDeserializer();
            case JSON -> createJsonDeserializer(targetType, false);
            case CUSTOM -> {
                if (customValueDeserializer == null) {
                    throw new TopicConfigurationException("CUSTOM value deserialization selected, but no KafkaValueDeserializer bean is registered");
                }
                yield (Deserializer<V>) customValueDeserializer;
            }
        };
        return wrapIfEnabled(delegate, false);
    }

    private <T> JacksonJsonDeserializer<T> createJsonDeserializer(@Nullable Class<T> targetType, boolean forKey) {
        boolean hasExplicitType = targetType != null && targetType != Object.class;
        JacksonJsonDeserializer<T> deserializer = hasExplicitType
                ? new JacksonJsonDeserializer<>(targetType, jsonMapper) : new JacksonJsonDeserializer<>(jsonMapper);
        deserializer.addTrustedPackages(trustedPackages.toArray(String[]::new));
        deserializer.setUseTypeHeaders(!hasExplicitType);
        deserializer.setRemoveTypeHeaders(false);
        if (forKey) deserializer.setUseTypeMapperForKey(true);
        return deserializer;
    }

    private <T> Deserializer<T> wrapIfEnabled(Deserializer<T> delegate, boolean isKey) {
        if (!errorHandlingEnabled) return delegate;
        return new ErrorHandlingDeserializer<>(delegate).keyDeserializer(isKey);
    }
}
