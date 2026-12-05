package kafka.consumer.error;

import kafka.core.model.TopicDefinition;
import kafka.core.topic.TopicCatalog;
import kafka.core.topic.TopicNameResolver;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/**
 * Default {@link DeadLetterDestinationResolver} routing failed records to {@code <topic><suffix>}.
 */
public class DefaultDeadLetterDestinationResolver implements DeadLetterDestinationResolver {

    private final TopicCatalog topicCatalog;
    private final TopicNameResolver topicNameResolver;
    private final String dltSuffix;

    public DefaultDeadLetterDestinationResolver(
            TopicCatalog topicCatalog,
            TopicNameResolver topicNameResolver,
            String dltSuffix
    ) {
        this.topicCatalog = topicCatalog;
        this.topicNameResolver = topicNameResolver;
        this.dltSuffix = (dltSuffix == null || dltSuffix.isBlank()) ? ".dlt" : dltSuffix;
    }

    @Override
    public TopicPartition resolve(ConsumerRecord<?, ?> record, Exception exception) {
        String dltTopic = topicNameResolver.resolveDlt(record.topic(), dltSuffix);
        int dltPartitions = topicCatalog.find(record.topic())
                .map(TopicDefinition::dltPartitions)
                .orElse(1);
        int targetPartition = dltPartitions <= 1 ? 0 : Math.floorMod(record.partition(), dltPartitions);
        return new TopicPartition(dltTopic, targetPartition);
    }
}
