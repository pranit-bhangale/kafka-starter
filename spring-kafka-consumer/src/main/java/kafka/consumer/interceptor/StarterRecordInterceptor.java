package kafka.consumer.interceptor;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jspecify.annotations.NonNull;
import org.springframework.kafka.listener.RecordInterceptor;

/**
 * Spring Kafka {@link RecordInterceptor} adapter delegating to {@link ConsumerInterceptorChain}.
 */
public class StarterRecordInterceptor<K, V> implements RecordInterceptor<K, V> {

    private final ConsumerInterceptorChain<K, V> interceptorChain;

    public StarterRecordInterceptor(ConsumerInterceptorChain<K, V> interceptorChain) {
        this.interceptorChain = interceptorChain;
    }

    @Override
    public ConsumerRecord<K, V> intercept(@NonNull ConsumerRecord<K, V> record, @NonNull Consumer<K, V> consumer) {
        return interceptorChain.applyBeforeIntercept(record);
    }

    @Override
    public void failure(@NonNull ConsumerRecord<K, V> record, @NonNull Exception exception, @NonNull Consumer<K, V> consumer) {
        interceptorChain.notifyError(record, exception);
    }
}
