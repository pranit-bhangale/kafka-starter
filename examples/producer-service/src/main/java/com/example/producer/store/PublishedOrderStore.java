package com.example.producer.store;

import com.example.producer.model.PublishedOrderRecord;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.stereotype.Component;

/**
 * Thread-safe in-memory collection of published order events.
 */
@Component
public class PublishedOrderStore {

    private final List<PublishedOrderRecord> publishedOrders = new CopyOnWriteArrayList<>();

    public void add(PublishedOrderRecord record) {
        publishedOrders.add(record);
    }

    public List<PublishedOrderRecord> findAll() {
        return List.copyOf(publishedOrders);
    }

    public void clear() {
        publishedOrders.clear();
    }
}
