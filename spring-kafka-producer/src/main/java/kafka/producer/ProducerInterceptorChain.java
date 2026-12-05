package kafka.producer;

import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.List;

public class ProducerInterceptorChain<K, V> {

    private final List<ProducerInterceptor<K, V>> interceptors;

    @SuppressWarnings("unchecked")
    public ProducerInterceptorChain(List<? extends ProducerInterceptor<?, ?>> interceptors) {
        this.interceptors = interceptors == null ? List.of() : interceptors.stream()
                .map(i -> (ProducerInterceptor<K, V>) i)
                .toList();
    }

    public MessageEnvelope<K, V> applyBeforeSend(MessageEnvelope<K, V> envelope) {
        MessageEnvelope<K, V> current = envelope;
        for (ProducerInterceptor<K, V> interceptor : interceptors) {
            current = interceptor.beforeSend(current);
        }
        return current;
    }

    public void notifySuccess(ProducerRecord<K, V> record, PublishResult<K, V> result) {
        for (ProducerInterceptor<K, V> interceptor : interceptors) {
            interceptor.onSuccess(record, result);
        }
    }

    public void notifyFailure(ProducerRecord<K, V> record, Throwable cause) {
        for (ProducerInterceptor<K, V> interceptor : interceptors) {
            interceptor.onFailure(record, cause);
        }
    }
}
