package kafka.producer;

import kafka.core.metadata.HeaderEnricher;
import kafka.core.model.MessageEnvelope;
import kafka.core.topic.TopicNameResolver;
import kafka.core.topic.TopicPartitionSelector;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Default {@link ProducerFactory} resolving physical topic names, selecting partitions,
 * and enriching standard starter headers.
 */
public class DefaultProducerFactory<K, V> implements ProducerFactory<K, V> {

    private final TopicNameResolver topicNameResolver;
    private final TopicPartitionSelector<K, V> partitionSelector;
    private final HeaderEnricher<K, V> headerEnricher;

    public DefaultProducerFactory(
            TopicNameResolver topicNameResolver,
            TopicPartitionSelector<K, V> partitionSelector,
            HeaderEnricher<K, V> headerEnricher
    ) {
        this.topicNameResolver = topicNameResolver;
        this.partitionSelector = partitionSelector;
        this.headerEnricher = headerEnricher;
    }

    @Override
    public ProducerRecord<K, V> create(MessageEnvelope<K, V> envelope) {
        String physicalTopic = topicNameResolver.resolve(envelope.topic());
        Integer partition = partitionSelector.selectPartition(physicalTopic, envelope);
        Map<String, String> enrichedHeaders = headerEnricher.enrich(envelope);

        RecordHeaders kafkaHeaders = new RecordHeaders();
        enrichedHeaders.forEach((key, value) -> {
            if (key != null && value != null) {
                kafkaHeaders.add(key, value.getBytes(StandardCharsets.UTF_8));
            }
        });

        return new ProducerRecord<>(
                physicalTopic,
                partition,
                envelope.timestamp().toEpochMilli(),
                envelope.key(),
                envelope.payload(),
                kafkaHeaders
        );
    }
}
