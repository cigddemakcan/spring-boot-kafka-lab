# Lab 05 — Multiple Topics & Event Types

## 1. Overview

This lab demonstrates how multiple Kafka topics and different event types can be used in an event-driven microservice architecture.

In the previous lab, a single event model was serialized into JSON, published to Kafka, and deserialized by another microservice.

In this lab, the architecture is extended to support multiple business events with different payload structures.

The Order Service publishes two types of events:

- `OrderCreatedEvent`
- `OrderCancelledEvent`

The Notification Service consumes these events through separate Kafka listeners.

The lab also explores topic design strategies, consumer group behavior, JSON type mapping, and event-based method dispatching.

## 2. Learning Objectives

- Creating and managing multiple Kafka topics
- Publishing different event types using a single KafkaTemplate
- Defining event-specific data models
- Understanding JSON type mapping
- Understanding Kafka type headers
- Consuming multiple topics within a single microservice
- Understanding automatic listener method invocation
- Understanding consumer groups across multiple topics
- Understanding the relationship between partitions, consumer groups, and concurrency
- Comparing separate-topic and shared-topic architectures
- Understanding event dispatching with `@KafkaHandler`
- Understanding ordering guarantees across topics and partitions

## 3. Technologies

| Technology | Purpose |
|---|---|
| Java 21 | Application development |
| Spring Boot | Microservice development |
| Spring Kafka | Kafka integration |
| Apache Kafka | Event streaming |
| Jackson | JSON serialization and deserialization |
| Docker Compose | Infrastructure management |
| Kafka UI | Topic and record inspection |
| Maven | Dependency and module management |
| Postman | REST API testing |

## 4. Architecture

The lab consists of two independent microservices communicating asynchronously through Kafka.

```text
                         Postman
                            |
                            | HTTP Request
                            v
                    +-----------------+
                    |  Order Service  |
                    |                 |
                    | OrderController |
                    | OrderService    |
                    | OrderProducer   |
                    +--------+--------+
                             |
                  +----------+----------+
                  |                     |
                  v                     v
        +-------------------+  +---------------------+
        | lab05-order-created|  |lab05-order-cancelled|
        +---------+---------+  +----------+----------+
                  |                       |
                  v                       v
        +-------------------------------------------+
        |           Notification Service            |
        |                                           |
        | receiveCreatedOrder()                     |
        | receiveCancelledOrder()                   |
        +-------------------------------------------+
```

The Order Service does not directly call the Notification Service.

Both services communicate with the Kafka broker independently.

This architecture provides asynchronous communication and reduces direct runtime dependencies between microservices.

## 5. Project Structure

```text
lab-05-multiple-topics/
├── README.md
├── order-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/kafkalab/order/
│       │   ├── OrderServiceApplication.java
│       │   ├── config/
│       │   │   └── KafkaConfig.java
│       │   ├── controller/
│       │   │   └── OrderController.java
│       │   ├── service/
│       │   │   └── OrderService.java
│       │   ├── producer/
│       │   │   └── OrderProducer.java
│       │   └── event/
│       │       ├── OrderCreatedEvent.java
│       │       └── OrderCancelledEvent.java
│       └── resources/
│           └── application.properties
└── notification-service/
    ├── pom.xml
    └── src/main/
        ├── java/com/kafkalab/notification/
        │   ├── NotificationServiceApplication.java
        │   ├── consumer/
        │   │   └── OrderConsumer.java
        │   └── event/
        │       ├── OrderCreatedEvent.java
        │       └── OrderCancelledEvent.java
        └── resources/
            └── application.properties
```

## 6. Business Events

An event represents something that has happened within a business domain.

Examples include:

- Order created
- Order cancelled
- Payment completed
- Stock updated
- Shipment delivered

Different business events may require different data structures.

An order creation event may contain product and price information, while an order cancellation event may contain a cancellation reason.

Using separate event models makes these business intentions explicit.

### OrderCreatedEvent

```java
public record OrderCreatedEvent(
        String orderId,
        Long customerId,
        String product,
        BigDecimal price
) {}
```

### OrderCancelledEvent

```java
public record OrderCancelledEvent(
        String orderId,
        Long customerId,
        String reason
) {}
```

Unlike the previous lab, a separate `status` field is not required because the event type itself represents the business action.

## 7. Kafka Topic Configuration

Two topics are created using Spring Kafka's `NewTopic` configuration.

```java
@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder
                .name("lab05-order-created")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderCancelledTopic() {
        return TopicBuilder
                .name("lab05-order-cancelled")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

| Topic | Partitions | Replication Factor |
|---|---:|---:|
| lab05-order-created | 3 | 1 |
| lab05-order-cancelled | 3 | 1 |

Each topic has its own partitions and independent record offsets.

Spring Boot's KafkaAdmin infrastructure creates or configures these topics during application startup.

A replication factor of one is used because the local development environment contains a single Kafka broker. This configuration does not provide broker-level fault tolerance.

## 8. Publishing Multiple Event Types

In Lab 04, the KafkaTemplate was restricted to a single event type.

```java
KafkaTemplate<String, OrderEvent>
```

In this lab, multiple event types must be published.

Therefore, the value type is changed to `Object`.

```java
KafkaTemplate<String, Object>
```

### OrderProducer

```java
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendCreatedOrder(OrderCreatedEvent event) {
        kafkaTemplate.send(
                "lab05-order-created",
                event.orderId(),
                event
        );
    }

    public void sendCancelledOrder(OrderCancelledEvent event) {
        kafkaTemplate.send(
                "lab05-order-cancelled",
                event.orderId(),
                event
        );
    }
}
```

A single KafkaTemplate can publish multiple Java object types because the configured JSON serializer handles their serialization.

Each `send()` invocation specifies three arguments:

| Argument | Purpose |
|---|---|
| Topic | Destination of the record |
| Key | Used for partition selection |
| Value | Event payload |

The order ID is used as the Kafka record key.

With the default key-based partitioning behavior and an unchanged partition count, records with the same serialized key are routed to the same partition within a topic.

Different keys may also be assigned to the same partition.

## 9. Service Layer

The service layer coordinates the business operation and delegates Kafka publishing to the producer.

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderProducer orderProducer;

    public void createOrder(OrderCreatedEvent event) {
        orderProducer.sendCreatedOrder(event);
    }

    public void cancelOrder(OrderCancelledEvent event) {
        orderProducer.sendCancelledOrder(event);
    }
}
```

Responsibilities are separated into three layers:

| Layer | Responsibility |
|---|---|
| Controller | Receives HTTP requests |
| Service | Coordinates business operations |
| Producer | Publishes events to Kafka |

This separation prevents Kafka-specific publishing logic from being directly embedded in the REST controller.

Order creation and cancellation are simulated in this lab. No database persistence or actual order state transition is implemented.

## 10. REST API Layer

```java
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(
            @RequestBody OrderCreatedEvent event
    ) {
        orderService.createOrder(event);
    }

    @PostMapping("/cancel")
    public void cancelOrder(
            @RequestBody OrderCancelledEvent event
    ) {
        orderService.cancelOrder(event);
    }
}
```

The controller exposes two endpoints.

| Method | Endpoint | Purpose |
|---|---|---|
| POST | /orders | Publish an order creation event |
| POST | /orders/cancel | Publish an order cancellation event |

For educational simplicity, event models are also used as HTTP request models.

In production applications, request DTOs and Kafka event models are generally separated because they represent different contracts.

## 11. JSON Serialization and Type Mapping

Kafka stores serialized record data rather than Java objects.

When an event is published, the JSON serializer converts the Java object into JSON bytes.

However, the Notification Service must determine which Java class should be used when deserializing the received data.

This becomes particularly important when multiple event types are supported.

### Producer Type Mapping

```properties
spring.kafka.producer.properties.spring.json.type.mapping=created:com.kafkalab.order.event.OrderCreatedEvent,cancelled:com.kafkalab.order.event.OrderCancelledEvent
```

The producer maps Java classes to logical type identifiers.

| Java Event | Type Identifier |
|---|---|
| OrderCreatedEvent | created |
| OrderCancelledEvent | cancelled |

Spring Kafka's JSON serializer includes type information in Kafka record headers by default.

Conceptually, an order creation record contains:

```text
Key: 101

Value:
{
    "orderId": "101",
    "customerId": 5,
    "product": "Laptop",
    "price": 25000
}

Header:
__TypeId__: created
```

The type identifier is stored in a Kafka header rather than being added as a field inside the JSON payload.

### Consumer Type Mapping

```properties
spring.kafka.consumer.properties.spring.json.type.mapping=created:com.kafkalab.notification.event.OrderCreatedEvent,cancelled:com.kafkalab.notification.event.OrderCancelledEvent
```

The consumer maps the received identifiers to its own Java classes.

```text
Order Service Java Class
           |
           v
       created
           |
           v
      Kafka Record
           |
           v
       created
           |
           v
Notification Service Java Class
```

The producer and consumer do not need to use identical Java package names.

They must, however, maintain compatible event structures and consistent type identifiers.

Type mapping reduces coupling to producer-side Java class names, but it does not eliminate the need for compatible event contracts.

## 12. Why Each Microservice Defines Its Own Event Classes

The Order Service and Notification Service are independent Java applications with separate classpaths.

Kafka does not transfer Java class definitions between microservices.

It transfers serialized data.

```text
Order Service
OrderCreatedEvent object
           |
           | Serialization
           v
       JSON bytes
           |
           | Kafka
           v
       JSON bytes
           |
           | Deserialization
           v
Notification Service
OrderCreatedEvent object
```

The Notification Service defines its own event class so that received JSON data can be converted into a strongly typed Java object.

Without an event class, the consumer could still receive raw JSON using a StringDeserializer.

However, additional parsing would be required to access individual fields.

An alternative architecture is to define event models in a shared Maven module:

```text
common-events/
├── OrderCreatedEvent.java
└── OrderCancelledEvent.java
         ^
         |
    +----+----+
    |         |
 Order     Notification
 Service      Service
```

This reduces code duplication but introduces a shared library dependency.

Independent event models are preferred in this lab to demonstrate service autonomy and type mapping.

## 13. Application Configuration

### Order Service

```properties
spring.application.name=lab05-order-service
server.port=8081

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer

spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer

spring.kafka.producer.properties.spring.json.type.mapping=created:com.kafkalab.order.event.OrderCreatedEvent,cancelled:com.kafkalab.order.event.OrderCancelledEvent
```

### Notification Service

```properties
spring.application.name=lab05-notification-service
server.port=8082

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.consumer.group-id=lab05-notification-group

spring.kafka.consumer.auto-offset-reset=earliest

spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer

spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer

spring.kafka.consumer.properties.spring.json.trusted.packages=com.kafkalab.notification.event

spring.kafka.consumer.properties.spring.json.use.type.headers=true

spring.kafka.consumer.properties.spring.json.type.mapping=created:com.kafkalab.notification.event.OrderCreatedEvent,cancelled:com.kafkalab.notification.event.OrderCancelledEvent
```

### Configuration Changes Compared to Lab 04

| Configuration | Lab 04 | Lab 05 |
|---|---|---|
| Event types | Single | Multiple |
| KafkaTemplate value type | OrderEvent | Object |
| JSON type headers | Ignored by consumer | Used by consumer |
| Default deserialization type | Configured | Removed |
| Type mapping | Not required | Configured |
| Topics | One | Two |
| Listener methods | One | Two |

A single default deserialization type is no longer used because the Notification Service must deserialize multiple event types.

## 14. Consuming Multiple Topics

A single microservice can contain multiple Kafka listener methods.

Each listener subscribes to its own topic.

```java
@Component
public class OrderConsumer {

    @KafkaListener(topics = "lab05-order-created")
    public void receiveCreatedOrder(OrderCreatedEvent event) {

        System.out.println("Order created: " + event.orderId());
        System.out.println("Customer: " + event.customerId());
        System.out.println("Product: " + event.product());
        System.out.println("Price: " + event.price());
    }

    @KafkaListener(topics = "lab05-order-cancelled")
    public void receiveCancelledOrder(OrderCancelledEvent event) {

        System.out.println("Order cancelled: " + event.orderId());
        System.out.println("Customer: " + event.customerId());
        System.out.println("Reason: " + event.reason());
    }
}
```

The topic subscription determines which listener receives a record.

JSON type mapping determines which Java object is created during deserialization.

These are separate responsibilities.

## 15. Automatic Listener Invocation

A Kafka listener is an entry point for asynchronous communication.

When the Notification Service starts, Spring Kafka creates listener containers and starts Kafka consumers.

These consumers subscribe to the configured topics and poll Kafka for available records.

When a record becomes available:

1. The consumer retrieves the record.
2. The JSON deserializer converts the payload into a Java event object.
3. Spring Kafka invokes the appropriate listener method.
4. The code inside the listener executes.

The producer does not directly invoke the listener method.

```text
Producer
   |
   v
Kafka Topic
   |
   | Consumer Poll
   v
Spring Kafka
   |
   | Automatic Method Invocation
   v
@KafkaListener Method
```

This behavior is similar to Spring MVC controller invocation.

| Annotation | Trigger | Framework |
|---|---|---|
| @PostMapping | Incoming HTTP request | Spring MVC |
| @KafkaListener | Consumed Kafka record | Spring Kafka |

The Notification Service does not require a separate HTTP request to process an event.

A Kafka-based consumer application does not necessarily require a REST controller or an HTTP server.

## 16. Complete Event Execution Flow

Consider an order cancellation request.

```text
POST /orders/cancel
        |
        v
Spring MVC
JSON -> OrderCancelledEvent
        |
        v
OrderController.cancelOrder(event)
        |
        v
OrderService.cancelOrder(event)
        |
        v
OrderProducer.sendCancelledOrder(event)
        |
        v
KafkaTemplate.send(topic, key, value)
        |
        v
JsonSerializer
        |
        v
lab05-order-cancelled
        |
        v
Kafka Consumer Poll
        |
        v
JsonDeserializer
        |
        v
Spring Kafka
        |
        v
receiveCancelledOrder(event)
        |
        v
Console Output
```

The producer and consumer execute in separate application processes.

The HTTP request does not directly execute the Notification Service method.

The Kafka record acts as the communication mechanism between the two services.

## 17. Consumer Groups Across Multiple Topics

Both listener methods use the consumer group configured in `application.properties`.

```properties
spring.kafka.consumer.group-id=lab05-notification-group
```

Conceptually:

```text
Consumer Group: lab05-notification-group

Consumer 1
    └── lab05-order-created

Consumer 2
    └── lab05-order-cancelled
```

Although both consumers belong to the same group, their topic subscriptions are different.

Each consumer receives records only from its subscribed topic.

Offsets are tracked independently for each combination of consumer group, topic, and partition.

### Defining Group IDs at Listener Level

Alternatively, group IDs can be specified directly in the listener annotation.

```java
@KafkaListener(
    topics = "lab05-order-created",
    groupId = "lab05-notification-group"
)
```

An explicitly configured listener group ID overrides the default group ID from application properties.

### Separate Groups for Separate Topics

Different groups can also be used:

```java
@KafkaListener(
    topics = "lab05-order-created",
    groupId = "created-notification-group"
)
```

```java
@KafkaListener(
    topics = "lab05-order-cancelled",
    groupId = "cancelled-notification-group"
)
```

This allows the two consumption workflows to have independent group management and rebalancing.

Using the same group is not a technical requirement.

The current implementation uses a shared default group for configuration simplicity.

### Consumer Group Scenarios

| Topic | Consumer Group | Behavior |
|---|---|---|
| Same | Same | Partition ownership is distributed among eligible consumers |
| Same | Different | Each group consumes records independently |
| Different | Same | Consumers read their subscribed topics within the same group |
| Different | Different | Independent topic subscriptions and group management |

These scenarios were discussed conceptually. The implemented lab uses different topics with the same consumer group.

## 18. Concurrency and Multiple Consumer Groups

Concurrency determines how many consumer instances a Spring Kafka listener container creates.

Consumer groups determine which consumers participate in the same consumption workflow.

For example:

```text
Topic: order-created
Partitions: P0, P1, P2

stock-group
    Consumer 1 -> P0, P1, P2

notification-group
    Consumer 1 -> P0, P1, P2
```

Both groups use `concurrency = 1`.

Nevertheless, both groups can independently consume records from all three partitions.

The partition-based limit on active consumers applies separately to each consumer group.

| Stock Concurrency | Notification Concurrency | Total Consumers |
|---:|---:|---:|
| 1 | 1 | 2 |
| 2 | 1 | 3 |
| 3 | 3 | 6 |
| 4 | 4 | 8, including 2 idle consumers |

This example assumes a three-partition topic and one listener instance per group.

Increasing concurrency changes parallelism within a group. It does not prevent other groups from consuming the same records.

This scenario was studied theoretically and was not implemented as an additional Stock Service.

## 19. Partition Distribution and Record Ordering

The order ID is used as the record key.

During Kafka UI inspection, the cancellation topic contained records with the following partition distribution:

| Key | Partition | Offset |
|---|---:|---:|
| 101 | 2 | 0 |
| 101 | 2 | 1 |
| 102 | 0 | 0 |
| 105 | 2 | 2 |

The observations demonstrate that:

- Records with key `101` were assigned to the same partition.
- Different keys, such as `101` and `105`, can share a partition.
- Offsets are independent for each partition.
- Partition distribution does not have to be perfectly balanced.
- A partition may remain empty.
- The customer ID does not affect partition selection because the order ID is used as the key.

Kafka preserves record log order within an individual partition.

It does not provide global ordering across all partitions or across multiple topics.

## 20. Shared Topic with Multiple Event Types

**Theoretical scenario — not implemented in this lab.**

Instead of creating a separate topic for every event type, related events can be published to a shared topic.

```text
Topic: order-events

Partition 0:
    Offset 0 -> OrderCreatedEvent
    Offset 1 -> OrderCancelledEvent
    Offset 2 -> OrderCreatedEvent
```

The producer can publish both event types to the same topic.

```java
public void sendCreatedOrder(OrderCreatedEvent event) {
    kafkaTemplate.send(
            "order-events",
            event.orderId(),
            event
    );
}

public void sendCancelledOrder(OrderCancelledEvent event) {
    kafkaTemplate.send(
            "order-events",
            event.orderId(),
            event
    );
}
```

JSON type mapping can still be used to deserialize each record into the appropriate Java event type.

### Event Dispatching with @KafkaHandler

A class-level `@KafkaListener` can be combined with multiple `@KafkaHandler` methods.

```java
@Component
@KafkaListener(topics = "order-events")
public class OrderConsumer {

    @KafkaHandler
    public void receiveCreated(OrderCreatedEvent event) {
        System.out.println("Created: " + event.orderId());
    }

    @KafkaHandler
    public void receiveCancelled(OrderCancelledEvent event) {
        System.out.println("Cancelled: " + event.orderId());
    }
}
```

Spring Kafka selects the appropriate handler based on the deserialized payload type.

This allows multiple event types to be processed through a single topic subscription.

### Important Distinction

Defining two separate listeners with the same topic and group ID does not automatically route records according to their Java event types.

Kafka distributes partition ownership, not Java object types.

Type-based dispatching must be handled at the application level, for example through `@KafkaHandler`.

## 21. Separate Topics vs Shared Topics

Choosing a topic structure is an architectural decision.

### Separate Topics

```text
order-created
order-cancelled
payment-completed
stock-updated
```

Advantages:

- Clear separation between business events
- Independent partition configuration
- Independent retention policies
- Independent topic-level access control
- Consumers can subscribe only to relevant event categories

Disadvantages:

- Increased number of topics
- Additional topic management
- No ordering guarantee across separate topics

### Shared Topics

```text
order-events
    ├── OrderCreatedEvent
    ├── OrderPaidEvent
    ├── OrderShippedEvent
    └── OrderCancelledEvent
```

Advantages:

- Related domain events can be grouped together.
- Events with the same key can preserve their Kafka log order within the same partition.
- Fewer topics need to be managed.

Disadvantages:

- Consumers may receive event types they do not need.
- Additional event dispatching or filtering is required.
- Event types share topic-level configuration.
- Event contract management becomes more important.

### Comparison

| Characteristic | Separate Topics | Shared Topic |
|---|---|---|
| Event separation | Topic level | Application level |
| Retention | Independent | Shared |
| Partition configuration | Independent | Shared |
| Access control | Topic-specific | Shared topic access |
| Cross-event ordering | Not guaranteed | Possible within the same partition |
| Consumer implementation | Topic-specific listeners | Type-based dispatching |

### Example: Order Lifecycle

```text
Topic: order-events
Key: 101
Partition: 0

Offset 0 -> OrderCreated
Offset 1 -> OrderPaid
Offset 2 -> OrderShipped
Offset 3 -> OrderDelivered
```

Keeping related lifecycle events in the same topic and partition can be useful when their relative ordering matters.

However, Kafka preserves the order in which records are appended to a partition. It does not automatically guarantee business-level chronological ordering when multiple producers or asynchronous processing are involved.

There is no universally correct topic design.

The decision depends on business requirements, ordering requirements, consumer responsibilities, scalability, retention, and security policies.

## 22. Real-World Notification Processing

The current Notification Service prints received event information to the console.

A production implementation would typically delegate notification processing to a dedicated service layer.

```java
@KafkaListener(topics = "lab05-order-created")
public void receiveCreatedOrder(OrderCreatedEvent event) {
    notificationService.sendOrderConfirmation(event);
}
```

The notification service could perform operations such as:

- Sending an email
- Sending an SMS
- Sending a push notification
- Persisting a notification record
- Retrieving customer contact information

Possible integrations include SMTP, Spring Mail, SendGrid, Twilio, and Firebase Cloud Messaging.

Kafka is responsible for transferring event data between applications. It is not responsible for delivering an email or SMS directly to a customer.

The current event models contain a customer ID but do not contain contact information. A production implementation would need an appropriate mechanism to obtain that information.

External notification integrations are outside the scope of this lab.

## 23. Running the Lab

Start the shared Kafka infrastructure from the repository root.

```bash
docker compose up -d
```

Start the Order Service and Notification Service using their respective Lab 05 application classes.

| Component | Address |
|---|---|
| Kafka Broker | localhost:9092 |
| Kafka UI | http://localhost:8080 |
| Order Service | http://localhost:8081 |
| Notification Service | http://localhost:8082 |

Stop applications from previous labs before starting Lab 05 to avoid port conflicts.

## 24. Testing

### Test 1 — Publish an Order Created Event

**Request**

```http
POST http://localhost:8081/orders
Content-Type: application/json
```

**Request Body**

```json
{
    "orderId": "101",
    "customerId": 5,
    "product": "Laptop",
    "price": 25000
}
```

**Expected Kafka Record**

```text
Topic: lab05-order-created
Key: 101
Type Identifier: created
```

**Expected Consumer Output**

```text
Order created: 101
Customer: 5
Product: Laptop
Price: 25000
```

### Test 2 — Publish an Order Cancelled Event

**Request**

```http
POST http://localhost:8081/orders/cancel
Content-Type: application/json
```

**Request Body**

```json
{
    "orderId": "101",
    "customerId": 5,
    "reason": "Customer request"
}
```

**Expected Kafka Record**

```text
Topic: lab05-order-cancelled
Key: 101
Type Identifier: cancelled
```

**Expected Consumer Output**

```text
Order cancelled: 101
Customer: 5
Reason: Customer request
```

### Test 3 — Inspect Kafka Topics

Open Kafka UI:

```text
http://localhost:8080
```

Inspect the following topics:

```text
lab05-order-created
lab05-order-cancelled
```

Verify the available records, keys, payloads, partitions, and offsets.

The Kafka record headers can also be inspected to verify the configured type identifiers.

### Test 4 — Observe Partition Distribution

Publish additional cancellation events using different order IDs.

Compare their partition assignments and offsets through Kafka UI.

Verify that repeated keys are assigned consistently when the partition count and partitioning configuration remain unchanged.

### Test Results

| Scenario | Status |
|---|---|
| Publishing order creation events | Completed |
| Publishing order cancellation events | Completed |
| Consuming different event types | Completed |
| Separate topic communication | Completed |
| Kafka UI record inspection | Completed |
| Partition and offset observation | Completed |
| Shared topic with @KafkaHandler | Theoretical |
| Separate consumer group alternatives | Theoretical |
| External notification delivery | Not implemented |

The exact consumer output shown above represents the expected output format. Successful consumption of both event types was confirmed during manual testing.

## 25. Troubleshooting

### Port 8080 Already in Use

During development, the Order Service failed to start because port 8080 was already occupied by Kafka UI.

The cause was incorrect content in the Order Service's `application.properties` file, which prevented the intended port configuration from being applied.

The configuration was corrected:

```properties
server.port=8081
```

The Notification Service uses:

```properties
server.port=8082
```

### Deserialization Problems

When consuming multiple event types, verify:

- Producer and consumer type identifiers match.
- Consumer event class names and package names are correct.
- Trusted packages include the consumer event models.
- Type headers are enabled.
- An obsolete single-event default type configuration has been removed.
- The correct Kafka topic is configured in each listener.

## 26. Current Limitations

This lab intentionally focuses on Kafka communication and event design.

The following features are not implemented:

- Database persistence
- Actual order creation and cancellation
- Real email or SMS delivery
- Producer acknowledgment result handling
- Advanced retry mechanisms
- Dead Letter Topics
- Idempotent event processing
- Transactional consistency
- Production-level security
- Automated integration tests

The KafkaTemplate sends records asynchronously. Therefore, a successful HTTP response alone does not guarantee successful Kafka publication or consumer processing.

These reliability concerns will be addressed in subsequent labs.

## 27. Key Takeaways

- A Kafka producer can publish multiple event types using a single KafkaTemplate.
- Different business events can have different payload structures.
- Kafka transfers serialized data rather than Java class definitions.
- JSON type mapping allows independent microservices to deserialize compatible events into their own Java classes.
- A microservice can contain multiple Kafka listeners.
- Spring Kafka automatically invokes listener methods when records are consumed.
- Topic subscriptions determine which records a consumer receives.
- Consumer groups and concurrency control consumption independently of event types.
- Different consumer groups can independently consume records from the same topic.
- Partition offsets are independent.
- Kafka ordering guarantees apply within individual partitions.
- Multiple event types can be stored in a shared topic.
- `@KafkaHandler` supports type-based event dispatching.
- Topic design should be driven by business and architectural requirements.
- Asynchronous communication removes the need for direct HTTP calls between event producers and consumers.

## 28. Next Lab

**Lab 06 — Database Integration & Event-Driven Microservices**

The next lab introduces persistent business operations and integrates Kafka with relational databases.

Topics include:

- PostgreSQL integration
- Spring Data JPA
- Database per Service pattern
- Persistent order creation
- Event publication following business operations
- Persistent consumer-side processing
- Event-driven microservice architecture

The focus shifts from basic Kafka communication to realistic backend business workflows.