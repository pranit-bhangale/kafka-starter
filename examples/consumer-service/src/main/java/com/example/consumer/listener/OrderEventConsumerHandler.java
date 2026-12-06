package com.example.consumer.listener;

import com.example.consumer.model.ConsumedOrderRecord;
import com.example.consumer.model.OrderEvent;
import com.example.consumer.store.ConsumedOrderStore;
import java.util.concurrent.CompletableFuture;
import kafka.consumer.handler.AsyncTopicMessageHandler;
import kafka.core.exception.NonRetryableKafkaException;
import kafka.core.model.MessageContext;
import org.springframework.stereotype.Component;

/**
 * Zero-boilerplate async consumer handling {@code orders.events} on Java 25 virtual threads.
 */
@Component
public class OrderEventConsumerHandler implements AsyncTopicMessageHandler<String, OrderEvent> {

    public static final String TOPIC = "orders.events";

    private final ConsumedOrderStore store;

    public OrderEventConsumerHandler(ConsumedOrderStore store) {
        this.store = store;
    }

    @Override
    public String topic() {
        return TOPIC;
    }

    @Override
    public int partitions() {
        return 3;
    }

    @Override
    public Class<OrderEvent> payloadType() {
        return OrderEvent.class;
    }

    @Override
    public CompletableFuture<Void> handleAsync(MessageContext<String, OrderEvent> context) {
        return CompletableFuture.runAsync(() -> {
            OrderEvent event = context.payload();
            if (event == null || event.quantity() <= 0) {
                throw new NonRetryableKafkaException("Order quantity must be positive");
            }
            store.addConsumed(ConsumedOrderRecord.from(context));
        });
    }
}
