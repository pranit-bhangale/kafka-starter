package kafka.core.model;

import org.jspecify.annotations.Nullable;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable definition of a Kafka topic, its partitioning, replication, and serialization settings.
 */
public record TopicDefinition(
        String logicalName,
        String name,
        int partitions,
        short replicas,
        SerializationFormat keySerialization,
        SerializationFormat valueSerialization,
        @Nullable Class<?> keyType,
        @Nullable Class<?> valueType,
        boolean dltEnabled,
        int dltPartitions,
        Map<String, String> configs
) {

    public TopicDefinition {
        if (name == null || name.isBlank()) throw new IllegalArgumentException("Topic name must not be blank");
        if (logicalName == null || logicalName.isBlank()) logicalName = name;
        if (partitions < 1) partitions = 1;
        if (replicas < 1) replicas = 1;
        if (keySerialization == null) keySerialization = SerializationFormat.STRING;
        if (valueSerialization == null) valueSerialization = SerializationFormat.JSON;
        if (dltPartitions < 1) dltPartitions = 1;
        configs = configs == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(configs));
    }

    public static TopicDefinition of(String name) {
        return builder(name).build();
    }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public static TopicDefinition of(String name, int partitions) {
        return builder(name).partitions(partitions).build();
    }

    public Builder toBuilder() {
        return new Builder(name)
                .logicalName(logicalName)
                .partitions(partitions)
                .replicas(replicas)
                .keySerialization(keySerialization)
                .valueSerialization(valueSerialization)
                .keyType(keyType)
                .valueType(valueType)
                .dltEnabled(dltEnabled)
                .dltPartitions(dltPartitions)
                .configs(configs);
    }

    public static final class Builder {
        private final String name;
        private final Map<String, String> configs = new LinkedHashMap<>();
        private @Nullable String logicalName;
        private int partitions = 1;
        private short replicas = 1;
        private SerializationFormat keySerialization = SerializationFormat.STRING;
        private SerializationFormat valueSerialization = SerializationFormat.JSON;
        private @Nullable Class<?> keyType = String.class;
        private @Nullable Class<?> valueType = Object.class;
        private boolean dltEnabled = true;
        private int dltPartitions = 1;

        private Builder(@Nullable String name) {
            this.name = name;
            this.logicalName = name;
        }

        public Builder logicalName(@Nullable String logicalName) {
            this.logicalName = logicalName;
            return this;
        }

        public Builder partitions(int partitions) {
            this.partitions = partitions;
            return this;
        }

        public Builder replicas(short replicas) {
            this.replicas = replicas;
            return this;
        }

        public Builder keySerialization(SerializationFormat keySerialization) {
            this.keySerialization = keySerialization;
            return this;
        }

        public Builder valueSerialization(SerializationFormat valueSerialization) {
            this.valueSerialization = valueSerialization;
            return this;
        }

        public Builder keyType(@Nullable Class<?> keyType) {
            this.keyType = keyType;
            return this;
        }

        public Builder valueType(@Nullable Class<?> valueType) {
            this.valueType = valueType;
            return this;
        }

        public Builder dltEnabled(boolean dltEnabled) {
            this.dltEnabled = dltEnabled;
            return this;
        }

        public Builder dltPartitions(int dltPartitions) {
            this.dltPartitions = dltPartitions;
            return this;
        }

        public Builder config(String key, String value) {
            if (key != null && value != null) this.configs.put(key, value);
            return this;
        }

        public Builder configs(@Nullable Map<String, String> configs) {
            if (configs != null) this.configs.putAll(configs);
            return this;
        }

        public TopicDefinition build() {
            return new TopicDefinition(
                    logicalName, name, partitions,
                    replicas, keySerialization, valueSerialization,
                    keyType, valueType, dltEnabled,
                    dltPartitions, configs
            );
        }
    }
}
