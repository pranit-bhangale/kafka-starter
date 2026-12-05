package kafka.core.model;

import java.util.Collections;
import java.util.List;

/**
 * Batch of inbound message contexts delivered together in batch consumption mode.
 *
 * @param <K> key type
 * @param <V> payload type
 */
public record BatchMessageContext<K, V>(
        List<MessageContext<K, V>> messages
) {

    public BatchMessageContext {
        messages = messages == null ? List.of() : Collections.unmodifiableList(messages);
    }

    public int size() {
        return messages.size();
    }

    public boolean isEmpty() {
        return messages.isEmpty();
    }
}
