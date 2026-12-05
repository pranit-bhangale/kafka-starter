package kafka.consumer.listener;

import kafka.consumer.handler.AsyncTopicMessageHandler;
import kafka.consumer.handler.TopicBatchMessageHandler;
import kafka.consumer.handler.TopicMessageHandler;
import kafka.core.client.ConsumerSubscription;
import kafka.core.topic.TopicNameResolver;
import kafka.core.topic.TopicProvisioner;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.SmartInitializingSingleton;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Automatically registers all {@link TopicMessageHandler}, {@link AsyncTopicMessageHandler},
 * and {@link TopicBatchMessageHandler} beans on application startup.
 */
public class TopicHandlerRegistrar<K, V> implements SmartInitializingSingleton, DisposableBean {

    private final KafkaMessageConsumer<K, V> messageConsumer;
    private final TopicNameResolver topicNameResolver;
    private final @Nullable TopicProvisioner topicProvisioner;
    private final List<TopicMessageHandler<?, ?>> handlers;
    private final List<AsyncTopicMessageHandler<?, ?>> asyncHandlers;
    private final List<TopicBatchMessageHandler<?, ?>> batchHandlers;
    private final List<ConsumerSubscription> subscriptions = new CopyOnWriteArrayList<>();

    public TopicHandlerRegistrar(
            KafkaMessageConsumer<K, V> messageConsumer,
            TopicNameResolver topicNameResolver,
            @Nullable TopicProvisioner topicProvisioner,
            List<? extends TopicMessageHandler<?, ?>> handlers,
            List<? extends AsyncTopicMessageHandler<?, ?>> asyncHandlers,
            List<? extends TopicBatchMessageHandler<?, ?>> batchHandlers
    ) {
        this.messageConsumer = messageConsumer;
        this.topicNameResolver = topicNameResolver;
        this.topicProvisioner = topicProvisioner;
        this.handlers = handlers == null ? List.of() : List.copyOf(handlers);
        this.asyncHandlers = asyncHandlers == null ? List.of() : List.copyOf(asyncHandlers);
        this.batchHandlers = batchHandlers == null ? List.of() : List.copyOf(batchHandlers);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void afterSingletonsInstantiated() {
        for (TopicMessageHandler<?, ?> rawHandler : handlers) {
            TopicMessageHandler<K, V> handler = (TopicMessageHandler<K, V>) rawHandler;
            provisionIfRequested(handler.topic(), handler.partitions());
            subscriptions.add(messageConsumer.consume(
                    handler.topic(), handler.partition(),
                    handler.groupId(), handler.concurrency(),
                    handler.payloadType(), handler::handle
            ));
        }
        for (AsyncTopicMessageHandler<?, ?> rawHandler : asyncHandlers) {
            AsyncTopicMessageHandler<K, V> handler = (AsyncTopicMessageHandler<K, V>) rawHandler;
            provisionIfRequested(handler.topic(), handler.partitions());
            subscriptions.add(messageConsumer.consumeAsync(
                    handler.topic(), handler.partition(),
                    handler.groupId(), handler.concurrency(),
                    handler.payloadType(), handler::handleAsync
            ));
        }
        for (TopicBatchMessageHandler<?, ?> rawHandler : batchHandlers) {
            TopicBatchMessageHandler<K, V> handler = (TopicBatchMessageHandler<K, V>) rawHandler;
            provisionIfRequested(handler.topic(), handler.partitions());
            subscriptions.add(messageConsumer.consumeBatch(
                    handler.topic(), handler.groupId(),
                    handler.concurrency(), handler.payloadType(),
                    handler::handle
            ));
        }
    }

    private void provisionIfRequested(String topic, int partitions) {
        if (topicProvisioner != null && partitions > 0) {
            topicProvisioner.ensureTopic(topicNameResolver.resolve(topic), partitions);
        }
    }

    public List<ConsumerSubscription> getSubscriptions() {
        return List.copyOf(subscriptions);
    }

    @Override
    public void destroy() {
        for (ConsumerSubscription subscription : subscriptions) {
            subscription.stop();
        }
        subscriptions.clear();
    }
}
