package com.example.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.consumer.listener.OrderEventConsumerHandler;
import com.example.consumer.store.ConsumedOrderStore;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(properties = {
        "kafka.starter.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "kafka.starter.consumer.retry.max-attempts=2",
        "kafka.starter.consumer.retry.backoff.initial-interval=50ms"
})
@EmbeddedKafka(partitions = 3, topics = {"orders.events", "orders.events.dlt"})
class ConsumerServiceApplicationTest {

    @Autowired
    private WebApplicationContext context;

    @Autowired
    private ConsumedOrderStore store;

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    private MockMvc mockMvc;
    private KafkaTemplate<String, Object> externalProducerTemplate;

    @BeforeEach
    void setUp() {
        store.clear();
        this.mockMvc = MockMvcBuilders.webAppContextSetup(context).build();

        Map<String, Object> props = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        JacksonJsonSerializer<Object> jsonSerializer = new JacksonJsonSerializer<>();
        this.externalProducerTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(props, StringSerializer::new, () -> jsonSerializer)
        );
    }

    @Test
    void consumesCrossServiceEventsIntoCollectionAndExposesViaRestApi() throws Exception {
        // Simulates an external producer DTO with a different Java type (Map)
        Map<String, Object> validOrder = Map.of(
                "orderId", "ORD-201",
                "customerName", "Charlie",
                "item", "USB-C Dock",
                "quantity", 3,
                "price", 89.0,
                "createdAt", Instant.now().toString()
        );
        externalProducerTemplate.send(OrderEventConsumerHandler.TOPIC, "ORD-201", validOrder)
                .get(15, TimeUnit.SECONDS);

        Awaitility.await().atMost(Duration.ofSeconds(15))
                .untilAsserted(() -> assertThat(store.findAllConsumed()).hasSize(1));

        mockMvc.perform(get("/api/consumed-orders"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1))
                .andExpect(jsonPath("$.orders[0].topic").value("orders.events"))
                .andExpect(jsonPath("$.orders[0].event.orderId").value("ORD-201"))
                .andExpect(jsonPath("$.orders[0].event.customerName").value("Charlie"));

        mockMvc.perform(get("/api/consumed-orders/ORD-201"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1))
                .andExpect(jsonPath("$.orders[0].event.item").value("USB-C Dock"));

        // Invalid quantity (<= 0) triggers NonRetryableKafkaException -> routed to DLT automatically
        Map<String, Object> invalidOrder = Map.of(
                "orderId", "ORD-BAD",
                "customerName", "Mallory",
                "item", "Broken Item",
                "quantity", 0,
                "price", 10.0,
                "createdAt", Instant.now().toString()
        );
        externalProducerTemplate.send(OrderEventConsumerHandler.TOPIC, "ORD-BAD", invalidOrder)
                .get(15, TimeUnit.SECONDS);

        Awaitility.await().atMost(Duration.ofSeconds(15))
                .untilAsserted(() -> assertThat(store.findAllDeadLetter()).hasSize(1));

        mockMvc.perform(get("/api/consumed-orders/dlt"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1))
                .andExpect(jsonPath("$.orders[0].topic").value("orders.events.dlt"))
                .andExpect(jsonPath("$.orders[0].event.orderId").value("ORD-BAD"));
    }
}
