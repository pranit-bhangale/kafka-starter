package kafka.core.topic;

import kafka.core.model.TopicDefinition;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Callback interface allowing clients to customize auto-created Kafka {@code NewTopic} definitions.
 */
@FunctionalInterface
public interface TopicCustomizer {

    void customize(TopicDefinition definition, TopicBuilder builder);
}
