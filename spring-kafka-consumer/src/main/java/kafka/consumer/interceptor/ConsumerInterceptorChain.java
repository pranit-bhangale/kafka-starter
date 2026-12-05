package kafka.consumer.interceptor;

import kafka.core.model.MessageContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.List;

/**
 * Ordered chain executing registered {@link KafkaConsumerInterceptor} beans.
 */
public class ConsumerInterceptorChain<K, V> {

    private final List<KafkaConsumerInterceptor<K, V>> interceptors;

    @SuppressWarnings("unchecked")
    public ConsumerInterceptorChain(List<? extends KafkaConsumerInterceptor<?, ?>> interceptors) {
        this.interceptors = interceptors == null ? List.of() : interceptors.stream()
                .map(i -> (KafkaConsumerInterceptor<K, V>) i)
                .toList();
    }

    public ConsumerRecord<K, V> applyBeforeIntercept(ConsumerRecord<K, V> record) {
        ConsumerRecord<K, V> current = record;
        for (KafkaConsumerInterceptor<K, V> interceptor : interceptors) {
            current = interceptor.beforeIntercept(current);
        }
        return current;
    }

    public void notifyBeforeHandle(MessageContext<K, V> context) {
        for (KafkaConsumerInterceptor<K, V> interceptor : interceptors) {
            interceptor.beforeHandle(context);
        }
    }

    public void notifyAfterHandle(MessageContext<K, V> context) {
        for (KafkaConsumerInterceptor<K, V> interceptor : interceptors) {
            interceptor.afterHandle(context);
        }
    }

    public void notifyError(ConsumerRecord<K, V> record, Exception exception) {
        for (KafkaConsumerInterceptor<K, V> interceptor : interceptors) {
            interceptor.onError(record, exception);
        }
    }
}
