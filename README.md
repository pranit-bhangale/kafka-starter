# Spring Kafka Starter

A plug-and-play, zero-boilerplate **Spring Boot 4.2.0 / Java 25** Kafka starter library. All Kafka
plumbing—serialization, deserialization, trusted JSON packages, producer idempotence/batching/compression,
virtual-thread consumer execution, retries, backoff, and dead-letter topic (DLT) routing—is configured in code by
default so client services need **zero Kafka YAML**.

## Modules

1. **`spring-kafka-core`** — Domain models (`MessageEnvelope`, `PublishResult`, `MessageContext`, `BatchMessageContext`,
   `TopicDefinition`, `StarterHeaders`), unified `KafkaClient` & `ConsumerSubscription`, topic catalog/provisioner,
   header enrichment, and Jackson 3 / String / ErrorHandling serializer & deserializer factories.
2. **`spring-kafka-producer`** — `MessageProducer`, `DefaultMessageProducer`, `ProducerFactory`,
   `ProducerInterceptorChain`, and `ProducerFailureHandler`.
3. **`spring-kafka-consumer`** — `TopicMessageHandler`, `AsyncTopicMessageHandler`, `TopicBatchMessageHandler`,
   `KafkaMessageConsumer`, `TopicHandlerRegistrar`, virtual-thread listener container management,
   `StarterRecordInterceptor`, retry/backoff policies, and DLT error handling.
4. **`spring-kafka-autoconfigure`** — `@AutoConfiguration` classes, `KafkaProperties`, and `DefaultKafkaClient`
   automatically enabled out of the box (`matchIfMissing = true`).
5. **`spring-kafka-starter`** — Single starter dependency pulling in `core`, `producer`, `consumer`, `autoconfigure`,
   `spring-boot-starter-kafka`, and `spring-boot-starter-jackson`.

## Client Dependency Setup

Add a single dependency to your Spring Boot 4.2.0 / Java 25 application:

```xml
<dependency>
    <groupId>io.github.pranit</groupId>
    <artifactId>spring-kafka-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

## Zero-YAML Defaults (Configured in Code)

No `application.yml` or `application.properties` is required for local development. Built-in code-level defaults:

- **Bootstrap Servers:** `localhost:9092` (falls back to `spring.kafka.bootstrap-servers` if set)
- **Consumer Group ID:** `${spring.application.name}-group` (fallback `default-consumer-group`)
- **Offset Reset & Commit:** `auto-offset-reset=earliest`, `enable.auto.commit=false`, `AckMode.RECORD`,
  `CooperativeStickyAssignor`
- **Serialization / Deserialization:** `StringSerializer` / `StringDeserializer` for keys; Jackson 3
  `JacksonJsonSerializer` (`addTypeInfo=true`) + `ErrorHandlingDeserializer<JacksonJsonDeserializer>`
  (`trustedPackages="*"`) for values
- **Producer Tuning:** `acks=all`, `enable.idempotence=true`, `retries=Integer.MAX_VALUE`, `compression.type=lz4`,
  `linger.ms=10`, `batch.size=32768`
- **Virtual Threads & Resilience:** Java 25 `VirtualThreadTaskExecutor` (`kafka-vt-`), exponential backoff retries (3
  attempts, 1s initial, 2x multiplier), and automatic `<topic>.dlt` dead-letter routing

Only override environment-specific settings when deploying outside localhost:

```yaml
spring:
  application:
    name: order-service

kafka:
  starter:
    bootstrap-servers: kafka-broker-1:9092,kafka-broker-2:9092
```

## Plug-and-Play Usage

### 1. Unified `KafkaClient` (Sync & Async Producer + Consumer)

```java
@Service
public class OrderService {

    private final KafkaClient kafkaClient;

    public OrderService(KafkaClient kafkaClient) {
        this.kafkaClient = kafkaClient;
    }

    // Produce sync (with optional partition)
    public PublishResult<String, OrderEvent> publishSync(OrderEvent event) {
        return kafkaClient.produce("orders", 0, event.orderId(), event);
    }

    // Produce async via CompletableFuture
    public CompletableFuture<PublishResult<String, OrderEvent>> publishAsync(OrderEvent event) {
        return kafkaClient.produceAsync("orders", event.orderId(), event);
    }

    // Programmatic sync/async consumer
    public ConsumerSubscription subscribe() {
        return kafkaClient.consumeAsync("orders", null, "order-workers", OrderEvent.class, ctx ->
                CompletableFuture.runAsync(() -> process(ctx.payload())));
    }
}
```

### 2. Declarative Consumers (`TopicMessageHandler`, `AsyncTopicMessageHandler`, or `@KafkaListener`)

```java
@Component
public class OrderEventHandler implements AsyncTopicMessageHandler<String, OrderEvent> {

    @Override
    public String topic() {
        return "orders";
    }

    @Override
    public int partitions() {
        return 6; // auto-provisioned if missing
    }

    @Override
    public Class<OrderEvent> payloadType() {
        return OrderEvent.class;
    }

    @Override
    public CompletableFuture<Void> handleAsync(MessageContext<String, OrderEvent> context) {
        return CompletableFuture.runAsync(() -> {
            OrderEvent event = context.payload();
            // business logic on virtual thread
        });
    }
}
```

Standard `@KafkaListener` and `KafkaTemplate` beans also work out of the box with zero configuration.

## Build, Test & Install Locally

```bash
mvn clean install
```
