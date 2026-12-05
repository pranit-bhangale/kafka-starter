package kafka.core.metadata;

import kafka.core.model.MessageEnvelope;
import kafka.core.model.StarterHeaders;

import java.util.LinkedHashMap;
import java.util.Map;

public class DefaultHeaderEnricher<K, V> implements HeaderEnricher<K, V> {

    private final String sourceService;
    private final CorrelationIdGenerator correlationIdGenerator;

    public DefaultHeaderEnricher(String sourceService, CorrelationIdGenerator correlationIdGenerator) {
        this.sourceService = (sourceService == null || sourceService.isBlank()) ? "kafka-starter-client" : sourceService;
        this.correlationIdGenerator = correlationIdGenerator;
    }

    @Override
    public Map<String, String> enrich(MessageEnvelope<K, V> envelope) {
        Map<String, String> headers = new LinkedHashMap<>(envelope.headers());
        String correlationId = envelope.correlationId();
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = headers.getOrDefault(StarterHeaders.CORRELATION_ID, correlationIdGenerator.generate());
        }
        headers.putIfAbsent(StarterHeaders.CORRELATION_ID, correlationId);
        headers.putIfAbsent(StarterHeaders.SOURCE_SERVICE, sourceService);
        headers.putIfAbsent(StarterHeaders.PUBLISHED_AT, envelope.timestamp().toString());
        return headers;
    }
}
