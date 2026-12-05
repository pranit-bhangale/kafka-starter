package kafka.core.topic;

import java.util.Collection;
import java.util.Optional;
import kafka.core.model.TopicDefinition;

/**
 * Registry of known {@link TopicDefinition} entries configured or registered at runtime.
 */
public interface TopicCatalog {

    Optional<TopicDefinition> find(String logicalOrPhysicalName);

    TopicDefinition getRequired(String logicalOrPhysicalName);

    Collection<TopicDefinition> getAll();

    void register(TopicDefinition definition);

    boolean contains(String logicalOrPhysicalName);
}
