package com.example.consumer.controller;

import com.example.consumer.model.ConsumedOrderRecord;
import com.example.consumer.store.ConsumedOrderStore;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST endpoints exposing the in-memory collections of consumed and dead-lettered orders.
 */
@RestController
@RequestMapping("/api/consumed-orders")
public class ConsumedOrderController {

    private final ConsumedOrderStore store;

    public ConsumedOrderController(ConsumedOrderStore store) {
        this.store = store;
    }

    @GetMapping
    public Map<String, Object> listConsumedOrders() {
        List<ConsumedOrderRecord> items = store.findAllConsumed();
        return Map.of(
                "count", items.size(),
                "orders", items
        );
    }

    @GetMapping("/{orderId}")
    public Map<String, Object> findByOrderId(@PathVariable String orderId) {
        List<ConsumedOrderRecord> matches = store.findByOrderId(orderId);
        return Map.of(
                "orderId", orderId,
                "count", matches.size(),
                "orders", matches
        );
    }

    @GetMapping("/dlt")
    public Map<String, Object> listDeadLetterOrders() {
        List<ConsumedOrderRecord> items = store.findAllDeadLetter();
        return Map.of(
                "count", items.size(),
                "orders", items
        );
    }

    @DeleteMapping
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void clearConsumedOrders() {
        store.clear();
    }
}
