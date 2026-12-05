package kafka.core.topic;

/**
 * Resolves logical topic keys or raw topic names to physical Kafka topic names and DLT names.
 */
@FunctionalInterface
public interface TopicNameResolver {

    String resolve(String topicOrLogicalName);

    default String resolveDlt(String topicOrLogicalName, String suffix) {
        String base = resolve(topicOrLogicalName);
        String effectiveSuffix = (suffix == null || suffix.isBlank()) ? ".dlt" : suffix;
        return base.endsWith(effectiveSuffix) ? base : base + effectiveSuffix;
    }
}
