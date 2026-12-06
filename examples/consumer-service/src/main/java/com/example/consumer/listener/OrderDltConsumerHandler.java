package com.example.consumer.listener;

import com.example.consumer.model.ConsumedOrderRecord;
import com.example.consumer.model.OrderEvent;
import com.example.consumer.store.ConsumedOrderStore;
import kafka.consumer.handler.TopicMessageHandler;
import kafka.core.model.MessageContext;
import org.springframework.stereotype.Component;

/**
 * Consumes dead-lettered order events routed to {@code orders.events.dlt}.
 */
@Component
public class OrderDltConsumerHandler implements TopicMessageHandler<String, OrderEvent> {

    public static final String DLT_TOPIC = OrderEventConsumerHandler.TOPIC + ".dlt";

    private final ConsumedOrderStore store;

    public OrderDltConsumerHandler(ConsumedOrderStore store) {
        this.store = store;
    }

    @Override
    public String topic() {
        return DLT_TOPIC;
    }

    @Override
    public Class<OrderEvent> payloadType() {
        return OrderEvent.class;
    }

    @Override
    public void handle(MessageContext<String, OrderEvent> context) {
        store.addDeadLetter(ConsumedOrderRecord.from(context));
    }
}
