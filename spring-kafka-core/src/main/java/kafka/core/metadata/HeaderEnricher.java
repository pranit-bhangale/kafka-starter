package kafka.core.metadata;

import java.util.Map;
import kafka.core.model.MessageEnvelope;

/**
 * Enriches outbound record headers with standard metadata such as correlation ID and source service.
 *
 * @param <K> key type
 * @param <V> payload type
 */
@FunctionalInterface
public interface HeaderEnricher<K, V> {

    Map<String, String> enrich(MessageEnvelope<K, V> envelope);
}
