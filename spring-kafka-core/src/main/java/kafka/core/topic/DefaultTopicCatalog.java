package kafka.core.topic;

import kafka.core.exception.TopicConfigurationException;
import kafka.core.model.TopicDefinition;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe default implementation of {@link TopicCatalog}.
 */
public class DefaultTopicCatalog implements TopicCatalog {

    private final Map<String, TopicDefinition> byLogicalName = new ConcurrentHashMap<>();
    private final Map<String, TopicDefinition> byPhysicalName = new ConcurrentHashMap<>();

    public DefaultTopicCatalog() {
    }

    public DefaultTopicCatalog(Collection<TopicDefinition> initialDefinitions) {
        if (initialDefinitions != null) initialDefinitions.forEach(this::register);
    }

    @Override
    public Optional<TopicDefinition> find(String logicalOrPhysicalName) {
        if (logicalOrPhysicalName == null || logicalOrPhysicalName.isBlank()) return Optional.empty();
        TopicDefinition found = byLogicalName.get(logicalOrPhysicalName);
        if (found == null) found = byPhysicalName.get(logicalOrPhysicalName);
        return Optional.ofNullable(found);
    }

    @Override
    public TopicDefinition getRequired(String logicalOrPhysicalName) {
        return find(logicalOrPhysicalName).orElseThrow(() ->
                new TopicConfigurationException("No topic configuration found for '" + logicalOrPhysicalName + "'"));
    }

    @Override
    public Collection<TopicDefinition> getAll() {
        Map<String, TopicDefinition> unique = new LinkedHashMap<>();
        byPhysicalName.values().forEach(def -> unique.put(def.name(), def));
        return Collections.unmodifiableCollection(unique.values());
    }

    @Override
    public void register(TopicDefinition definition) {
        if (definition == null) return;
        byLogicalName.put(definition.logicalName(), definition);
        byPhysicalName.put(definition.name(), definition);
    }

    @Override
    public boolean contains(String logicalOrPhysicalName) {
        return find(logicalOrPhysicalName).isPresent();
    }
}
