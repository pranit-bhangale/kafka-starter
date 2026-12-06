package com.example.consumer.store;

import com.example.consumer.model.ConsumedOrderRecord;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.stereotype.Component;

/**
 * Thread-safe in-memory collections storing consumed orders and dead-lettered orders.
 */
@Component
public class ConsumedOrderStore {

    private final List<ConsumedOrderRecord> consumedOrders = new CopyOnWriteArrayList<>();
    private final List<ConsumedOrderRecord> deadLetterOrders = new CopyOnWriteArrayList<>();

    public void addConsumed(ConsumedOrderRecord record) {
        consumedOrders.add(record);
    }

    public void addDeadLetter(ConsumedOrderRecord record) {
        deadLetterOrders.add(record);
    }

    public List<ConsumedOrderRecord> findAllConsumed() {
        return List.copyOf(consumedOrders);
    }

    public List<ConsumedOrderRecord> findByOrderId(String orderId) {
        return consumedOrders.stream()
                .filter(item -> item.event() != null && orderId.equals(item.event().orderId()))
                .toList();
    }

    public List<ConsumedOrderRecord> findAllDeadLetter() {
        return List.copyOf(deadLetterOrders);
    }

    public void clear() {
        consumedOrders.clear();
        deadLetterOrders.clear();
    }
}
