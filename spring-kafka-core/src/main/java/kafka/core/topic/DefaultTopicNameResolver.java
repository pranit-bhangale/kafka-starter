package kafka.core.topic;

import kafka.core.model.TopicDefinition;

/**
 * Resolves logical topic names via {@link TopicCatalog}, falling back directly to the given name
 * so clients can pass physical topic names with zero YAML configuration.
 */
public class DefaultTopicNameResolver implements TopicNameResolver {

    private final TopicCatalog topicCatalog;

    public DefaultTopicNameResolver(TopicCatalog topicCatalog) {
        this.topicCatalog = topicCatalog;
    }

    @Override
    public String resolve(String topicOrLogicalName) {
        if (topicOrLogicalName == null || topicOrLogicalName.isBlank()) {
            throw new IllegalArgumentException("Topic name must not be blank");
        }
        return topicCatalog.find(topicOrLogicalName)
                .map(TopicDefinition::name)
                .orElse(topicOrLogicalName);
    }
}
