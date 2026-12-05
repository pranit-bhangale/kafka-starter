package kafka.core.topic;

import kafka.core.model.TopicDefinition;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * On-demand topic provisioner ensuring topics and partition counts exist in Kafka when
 * clients provide topic/partition metadata programmatically without YAML.
 */
public class TopicProvisioner {

    private static final Logger log = LoggerFactory.getLogger(TopicProvisioner.class);

    private final @Nullable KafkaAdmin kafkaAdmin;
    private final TopicCatalog topicCatalog;
    private final List<TopicCustomizer> customizers;
    private final boolean autoCreateTopics;
    private final int defaultPartitions;
    private final short defaultReplicas;
    private final Map<String, String> defaultTopicConfigs;
    private final Set<String> ensuredTopics = ConcurrentHashMap.newKeySet();

    public TopicProvisioner(
            @Nullable KafkaAdmin kafkaAdmin, TopicCatalog topicCatalog,
            List<TopicCustomizer> customizers, boolean autoCreateTopics
    ) {
        this(kafkaAdmin, topicCatalog, customizers, autoCreateTopics, 1, (short) 1, Map.of());
    }

    public TopicProvisioner(
            @Nullable KafkaAdmin kafkaAdmin, TopicCatalog topicCatalog,
            List<TopicCustomizer> customizers, boolean autoCreateTopics,
            int defaultPartitions, short defaultReplicas,
            @Nullable Map<String, String> defaultTopicConfigs
    ) {
        this.kafkaAdmin = kafkaAdmin;
        this.topicCatalog = topicCatalog;
        this.customizers = customizers == null ? List.of() : List.copyOf(customizers);
        this.autoCreateTopics = autoCreateTopics;
        this.defaultPartitions = Math.max(1, defaultPartitions);
        this.defaultReplicas = (short) Math.max(1, defaultReplicas);
        this.defaultTopicConfigs = defaultTopicConfigs == null ? Map.of() : Map.copyOf(defaultTopicConfigs);
    }

    public void ensureTopic(String topic, int partitions) {
        int effectivePartitions = Math.max(defaultPartitions, partitions);
        TopicDefinition definition = TopicDefinition.builder(topic)
                .partitions(effectivePartitions)
                .replicas(defaultReplicas)
                .configs(defaultTopicConfigs)
                .build();
        ensureTopic(definition);
    }

    public void ensureTopic(TopicDefinition definition) {
        topicCatalog.register(definition);
        if (!autoCreateTopics || kafkaAdmin == null || !ensuredTopics.add(definition.name())) return;
        NewTopic newTopic = buildNewTopic(definition);
        try (AdminClient client = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            client.createTopics(List.of(newTopic)).all().get(5, TimeUnit.SECONDS);
            log.debug("Auto-provisioned Kafka topic ['{}'] with [{}] partition(s) and [{}] replica(s)", definition.name(), definition.partitions(), definition.replicas());
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof TopicExistsException) {
                log.debug("Kafka topic ['{}'] already exists", definition.name());
            } else {
                ensuredTopics.remove(definition.name());
                log.warn("Could not auto-provision Kafka topic ['{}'] : [{}]", definition.name(), ex.getMessage());
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            ensuredTopics.remove(definition.name());
        } catch (TimeoutException | RuntimeException ex) {
            ensuredTopics.remove(definition.name());
            log.warn("Could not auto-provision Kafka topic ['{}'] : [{}]", definition.name(), ex.getMessage());
        }
    }

    public NewTopic buildNewTopic(TopicDefinition definition) {
        short effectiveReplicas = (short) Math.max(defaultReplicas, definition.replicas());
        Map<String, String> mergedConfigs = new LinkedHashMap<>(defaultTopicConfigs);
        mergedConfigs.putAll(definition.configs());
        TopicBuilder builder = TopicBuilder.name(definition.name())
                .partitions(Math.max(1, definition.partitions()))
                .replicas(effectiveReplicas);
        if (!mergedConfigs.isEmpty()) builder.configs(mergedConfigs);
        for (TopicCustomizer customizer : customizers) {
            customizer.customize(definition, builder);
        }
        return builder.build();
    }
}
