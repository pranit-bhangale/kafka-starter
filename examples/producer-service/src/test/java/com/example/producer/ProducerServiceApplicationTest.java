package com.example.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.producer.store.PublishedOrderStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(properties = {
        "kafka.starter.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
@EmbeddedKafka(partitions = 3, topics = "orders.events")
class ProducerServiceApplicationTest {

    @Autowired
    private WebApplicationContext context;

    @Autowired
    private PublishedOrderStore store;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        store.clear();
        this.mockMvc = MockMvcBuilders.webAppContextSetup(context).build();
    }

    @Test
    void publishesSyncAndAsyncAndExposesCollectionViaApi() throws Exception {
        String syncPayload = """
                {
                  "orderId": "ORD-101",
                  "customerName": "Alice",
                  "item": "Mechanical Keyboard",
                  "quantity": 2,
                  "price": 129.99,
                  "partition": 1
                }
                """;

        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(syncPayload))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.topic").value("orders.events"))
                .andExpect(jsonPath("$.partition").value(1))
                .andExpect(jsonPath("$.mode").value("SYNC"))
                .andExpect(jsonPath("$.event.orderId").value("ORD-101"));

        String asyncPayload = """
                {
                  "orderId": "ORD-102",
                  "customerName": "Bob",
                  "item": "4K Monitor",
                  "quantity": 1,
                  "price": 399.50
                }
                """;

        MvcResult asyncResult = mockMvc.perform(post("/api/orders/async")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(asyncPayload))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(asyncResult))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.topic").value("orders.events"))
                .andExpect(jsonPath("$.mode").value("ASYNC"))
                .andExpect(jsonPath("$.event.orderId").value("ORD-102"));

        mockMvc.perform(get("/api/orders"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(2))
                .andExpect(jsonPath("$.orders[0].event.orderId").value("ORD-101"))
                .andExpect(jsonPath("$.orders[1].event.orderId").value("ORD-102"));

        assertThat(store.findAll()).hasSize(2);

        mockMvc.perform(delete("/api/orders"))
                .andExpect(status().isNoContent());
        assertThat(store.findAll()).isEmpty();
    }
}
