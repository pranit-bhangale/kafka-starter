package kafka.core.model;

/**
 * Supported serialization and deserialization formats for Kafka keys and values.
 */
public enum SerializationFormat {
    STRING,
    JSON,
    BYTE_ARRAY,
    CUSTOM
}
