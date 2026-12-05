package kafka.core;

import kafka.core.constant.Header;
import kafka.core.exception.TopicConfigurationException;
import kafka.core.metadata.DefaultHeaderEnricher;
import kafka.core.model.MessageEnvelope;
import kafka.core.model.SerializationFormat;
import kafka.core.model.TopicDefinition;
import kafka.core.serialization.DefaultDeserializerFactory;
import kafka.core.serialization.KafkaSerializerFactory;
import kafka.core.topic.DefaultTopicCatalog;
import kafka.core.topic.DefaultTopicNameResolver;
import kafka.core.topic.TopicProvisioner;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoreModuleUnitTest {

    @Test
    void topicDefinitionBuilderAndCatalogResolveNames() {
        TopicDefinition definition = TopicDefinition.builder("orders.v1")
                .logicalName("orders")
                .partitions(6)
                .replicas((short) 3)
                .dltPartitions(2)
                .config("retention.ms", "86400000")
                .build();

        DefaultTopicCatalog catalog = new DefaultTopicCatalog(List.of(definition));
        DefaultTopicNameResolver resolver = new DefaultTopicNameResolver(catalog);
        assertThat(resolver.resolve("orders")).isEqualTo("orders.v1");
        assertThat(resolver.resolve("ad-hoc.topic")).isEqualTo("ad-hoc.topic");
        assertThat(resolver.resolveDlt("orders", ".dlt")).isEqualTo("orders.v1.dlt");
        assertThat(catalog.getRequired("orders.v1").replicas()).isEqualTo((short) 3);
        assertThatThrownBy(() -> catalog.getRequired("missing"))
                .isInstanceOf(TopicConfigurationException.class);
    }

    @Test
    void topicProvisionerAppliesProductionDefaultsAndCustomizers() {
        TopicProvisioner provisioner = new TopicProvisioner(
                null, new DefaultTopicCatalog(),
                List.of((def, builder) -> builder.config("cleanup.policy", "compact")),
                true, 3, (short) 3,
                Map.of("min.insync.replicas", "2")
        );
        NewTopic built = provisioner.buildNewTopic(TopicDefinition.builder("payments")
                .partitions(6)
                .build()
        );
        assertThat(built.name()).isEqualTo("payments");
        assertThat(built.numPartitions()).isEqualTo(6);
        assertThat(built.replicationFactor()).isEqualTo((short) 3);
        assertThat(built.configs())
                .containsEntry("min.insync.replicas", "2")
                .containsEntry("cleanup.policy", "compact");
    }

    @Test
    void headerEnricherAndMessageEnvelopeBuilderPopulateCorrelationMetadata() {
        MessageEnvelope<String, String> envelope = MessageEnvelope.<String, String>builder("orders")
                .partition(2)
                .key("k-1")
                .payload("hello")
                .header("X-Custom", "v1")
                .build();
        DefaultHeaderEnricher<String, String> enricher = new DefaultHeaderEnricher<>("order-svc", () -> "corr-123");
        Map<String, String> enriched = enricher.enrich(envelope);
        assertThat(enriched)
                .containsEntry(Header.CORRELATION_ID, "corr-123")
                .containsEntry(Header.SOURCE_SERVICE, "order-svc")
                .containsEntry("X-Custom", "v1")
                .containsKey(Header.PUBLISHED_AT);
    }

    @Test
    void dltValueSerializerPreservesRawBytesAndSerializesObjects() {
        KafkaSerializerFactory serializerFactory =
                new KafkaSerializerFactory(null, true, null, null);
        byte[] jsonBytes;
        try (Serializer<Object> dltSerializer = serializerFactory.createDltValueSerializer(SerializationFormat.JSON)) {
            byte[] rawPoison = "{not-valid-json".getBytes(StandardCharsets.UTF_8);
            assertThat(dltSerializer.serialize("orders.dlt", rawPoison)).isEqualTo(rawPoison);
            assertThat(dltSerializer.serialize("orders.dlt", "plain-text"))
                    .isEqualTo("plain-text".getBytes(StandardCharsets.UTF_8));
            jsonBytes = dltSerializer.serialize("orders.dlt", new SampleDto("s1", 4));
        }
        assertThat(new String(jsonBytes, StandardCharsets.UTF_8)).contains("\"id\":\"s1\"");
    }

    @Test
    void deserializerFactoryWrapsErrorHandlingAndIgnoresTypeHeaderWhenExplicitTargetGiven() {
        KafkaSerializerFactory serializerFactory =
                new KafkaSerializerFactory(null, true, null, null);
        DefaultDeserializerFactory deserializerFactory =
                new DefaultDeserializerFactory(null, List.of("*"), true, null, null);
        RecordHeaders headers;
        byte[] payload;
        try (Serializer<Object> jsonSerializer = serializerFactory.createValueSerializer(SerializationFormat.JSON)) {
            headers = new RecordHeaders();
            headers.add("__TypeId__", "com.other.service.ForeignDto".getBytes(StandardCharsets.UTF_8));
            payload = jsonSerializer.serialize("orders", headers, Map.of("id", "x1", "count", 7));
        }
        Deserializer<SampleDto> typedDeserializer = deserializerFactory.createValueDeserializer(SerializationFormat.JSON, SampleDto.class);
        assertThat(typedDeserializer).isInstanceOf(ErrorHandlingDeserializer.class);
        SampleDto deserialized = typedDeserializer.deserialize("orders", headers, payload);
        assertThat(deserialized).isEqualTo(new SampleDto("x1", 7));
    }

    public record SampleDto(String id, int count) {
    }
}
