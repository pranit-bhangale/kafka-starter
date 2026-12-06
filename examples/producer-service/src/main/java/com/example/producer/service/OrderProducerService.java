package com.example.producer.service;

import com.example.producer.model.CreateOrderRequest;
import com.example.producer.model.OrderEvent;
import com.example.producer.model.PublishedOrderRecord;
import com.example.producer.store.PublishedOrderStore;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import kafka.core.client.KafkaClient;
import kafka.core.model.MessageEnvelope;
import kafka.core.model.PublishResult;
import org.springframework.stereotype.Service;

/**
 * Service using {@link KafkaClient} to publish order events synchronously and asynchronously
 * without any manual Kafka configuration.
 */
@Service
public class OrderProducerService {

    public static final String DEFAULT_TOPIC = "orders.events";

    private final KafkaClient kafkaClient;
    private final PublishedOrderStore store;

    public OrderProducerService(KafkaClient kafkaClient, PublishedOrderStore store) {
        this.kafkaClient = kafkaClient;
        this.store = store;
    }

    public PublishedOrderRecord publishSync(CreateOrderRequest request) {
        String topic = resolveTopic(request.topic());
        OrderEvent event = request.toEvent();

        PublishResult<String, OrderEvent> result = request.partition() != null
                ? kafkaClient.produce(topic, request.partition(), event.orderId(), event)
                : kafkaClient.produce(topic, event.orderId(), event);

        PublishedOrderRecord record = toPublishedRecord("SYNC", event, result);
        store.add(record);
        return record;
    }

    public CompletableFuture<PublishedOrderRecord> publishAsync(CreateOrderRequest request) {
        String topic = resolveTopic(request.topic());
        OrderEvent event = request.toEvent();

        CompletableFuture<PublishResult<String, OrderEvent>> future = request.partition() != null
                ? kafkaClient.produceAsync(topic, request.partition(), event.orderId(), event)
                : kafkaClient.produceAsync(topic, event.orderId(), event);

        return future.thenApply(result -> {
            PublishedOrderRecord record = toPublishedRecord("ASYNC", event, result);
            store.add(record);
            return record;
        });
    }

    public CompletableFuture<List<PublishedOrderRecord>> publishBulkAsync(List<CreateOrderRequest> requests) {
        List<MessageEnvelope<String, OrderEvent>> envelopes = requests.stream()
                .map(req -> {
                    OrderEvent event = req.toEvent();
                    return MessageEnvelope.of(resolveTopic(req.topic()), req.partition(), event.orderId(), event);
                })
                .toList();

        return kafkaClient.produceBatchAsync(envelopes)
                .thenApply(results -> results.stream()
                        .map(result -> {
                            PublishedOrderRecord record = toPublishedRecord("BATCH_ASYNC", result.payload(), result);
                            store.add(record);
                            return record;
                        })
                        .toList());
    }

    public List<PublishedOrderRecord> getPublishedOrders() {
        return store.findAll();
    }

    public void clearHistory() {
        store.clear();
    }

    private String resolveTopic(String topic) {
        return (topic == null || topic.isBlank()) ? DEFAULT_TOPIC : topic;
    }

    private PublishedOrderRecord toPublishedRecord(
            String mode,
            OrderEvent event,
            PublishResult<String, OrderEvent> result
    ) {
        return PublishedOrderRecord.builder()
                .topic(result.topic())
                .partition(result.partition())
                .offset(result.offset())
                .correlationId(result.correlationId())
                .publishedAt(result.timestamp())
                .mode(mode)
                .event(event)
                .build();
    }
}
