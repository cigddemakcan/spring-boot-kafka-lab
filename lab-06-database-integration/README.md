# Lab 06 — Database Integration & Event-Driven Microservices

## 1. Overview

This lab demonstrates how to integrate Apache Kafka into a database-backed microservice architecture using Spring Boot, PostgreSQL, Spring Data JPA, and Flyway.

Unlike previous labs, events are no longer generated solely from incoming HTTP requests. Business data is first persisted in a database, and an event is subsequently published to Kafka.

A separate microservice consumes the event and performs its own database operation.

The primary objective is to understand how traditional Spring Boot applications can communicate asynchronously through an event-driven architecture.

## 2. Learning Objectives

- Understand the Database per Service pattern.
- Integrate PostgreSQL with Kafka-based microservices.
- Manage database schemas using Flyway.
- Separate request DTOs, persistence entities, and event models.
- Publish events after persisting business data.
- Consume Kafka events and perform database operations.
- Understand asynchronous communication between microservices.
- Understand how previously unconsumed events can be processed later.
- Design Kafka listeners according to business requirements.
- Recognize consistency and reliability challenges in distributed systems.

## 3. Technologies

| Technology | Purpose |
|---|---|
| Java 21 | Programming language |
| Spring Boot | Application framework |
| Spring Web | REST API development |
| Spring Data JPA | Database access |
| Hibernate | ORM implementation |
| PostgreSQL | Persistent data storage |
| Apache Kafka | Event streaming |
| Spring Kafka | Kafka integration |
| Flyway | Database schema migrations |
| Docker Compose | Infrastructure management |
| Kafka UI | Topic and event inspection |
| Postman | API testing |
| Maven | Dependency and module management |
| Lombok | Boilerplate reduction |

## 4. System Architecture

```mermaid
flowchart TD
    Client[HTTP Client / Postman]
    Controller[Order Controller]
    OrderService[Order Service]
    OrderRepository[Order Repository]
    OrderDB[(Order Database)]
    Producer[Order Producer]
    Kafka[Kafka: lab06-order-created]
    Consumer[Order Consumer]
    NotificationService[Notification Service]
    NotificationRepository[Notification Repository]
    NotificationDB[(Notification Database)]

    Client --> Controller
    Controller --> OrderService
    OrderService --> OrderRepository
    OrderRepository --> OrderDB
    OrderService --> Producer
    Producer --> Kafka
    Kafka --> Consumer
    Consumer --> NotificationService
    NotificationService --> NotificationRepository
    NotificationRepository --> NotificationDB
```

The architecture consists of two independent microservices:

### Order Service

Responsible for:

- Receiving order creation requests.
- Persisting orders in its own database.
- Creating order events.
- Publishing events to Kafka.

### Notification Service

Responsible for:

- Consuming order events from Kafka.
- Creating notification records.
- Persisting notifications in its own database.

The services do not communicate through direct HTTP calls.

Kafka acts as an asynchronous communication layer between them.

## 5. Database per Service Pattern

Each microservice owns and manages its own database.

| Microservice | Database | Table |
|---|---|---|
| Order Service | order_db | orders |
| Notification Service | notification_db | notifications |

The Order Service does not directly insert records into the Notification Service database.

Instead, it publishes an event describing a completed business operation.

The Notification Service independently decides how to process that event.

### Benefits

- Independent database schemas.
- Reduced coupling between services.
- Independent deployment and development.
- Clear data ownership.
- Independent database migrations.
- Reduced dependency on shared persistence models.

Database per Service does not necessarily require a separate physical database server for every microservice.

Separate PostgreSQL containers are used in this lab to make database ownership and isolation easier to understand.

## 6. Infrastructure

The infrastructure is managed using the shared Docker Compose configuration located in the root directory.

| Container | Host Port | Purpose |
|---|---:|---|
| kafka-lab-broker | 9092 | Kafka broker |
| kafka-lab-ui | 8080 | Kafka management interface |
| kafka-lab-order-db | 5433 | Order PostgreSQL database |
| kafka-lab-notification-db | 5434 | Notification PostgreSQL database |

The Spring Boot applications run locally.

| Application | Port |
|---|---:|
| Order Service | 8081 |
| Notification Service | 8082 |

Start the infrastructure:

```bash
docker compose up -d
```

Verify running containers:

```bash
docker compose ps
```

Kafka UI:

```text
http://localhost:8080
```

The infrastructure uses local development credentials and unencrypted Kafka communication. These settings are not intended for production environments.

## 7. Project Structure

```text
lab-06-database-integration/
├── README.md
├── order-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/kafkalab/order/
│       │   ├── config/
│       │   │   └── KafkaConfig.java
│       │   ├── controller/
│       │   │   └── OrderController.java
│       │   ├── dto/
│       │   │   └── CreateOrderRequest.java
│       │   ├── entity/
│       │   │   └── Order.java
│       │   ├── event/
│       │   │   └── OrderEvent.java
│       │   ├── producer/
│       │   │   └── OrderProducer.java
│       │   ├── repository/
│       │   │   └── OrderRepository.java
│       │   ├── service/
│       │   │   └── OrderService.java
│       │   └── OrderServiceApplication.java
│       └── resources/
│           ├── application.properties
│           └── db/migration/
│               └── V1__create_orders_table.sql
└── notification-service/
    ├── pom.xml
    └── src/main/
        ├── java/com/kafkalab/notification/
        │   ├── consumer/
        │   │   └── OrderConsumer.java
        │   ├── entity/
        │   │   └── Notification.java
        │   ├── event/
        │   │   └── OrderEvent.java
        │   ├── repository/
        │   │   └── NotificationRepository.java
        │   ├── service/
        │   │   └── NotificationService.java
        │   └── NotificationServiceApplication.java
        └── resources/
            ├── application.properties
            └── db/migration/
                └── V1__create_notifications_table.sql
```

Both applications are independent Maven modules registered in the root project.

## 8. Maven Dependencies

In addition to the Spring Web and Spring Kafka dependencies used in previous labs, database integration requires the following dependencies:

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-data-jpa</artifactId>
</dependency>

<dependency>
    <groupId>org.postgresql</groupId>
    <artifactId>postgresql</artifactId>
    <scope>runtime</scope>
</dependency>

<dependency>
    <groupId>org.flywaydb</groupId>
    <artifactId>flyway-core</artifactId>
</dependency>

<dependency>
    <groupId>org.flywaydb</groupId>
    <artifactId>flyway-database-postgresql</artifactId>
</dependency>
```

Spring Data JPA provides repository abstractions, PostgreSQL provides database connectivity, and Flyway manages database schema migrations.

## 9. Database Schema Management with Flyway

Flyway manages database schema changes through versioned SQL migration files.

Migration files are located under:

```text
src/main/resources/db/migration/
```

### Order Database Migration

`V1__create_orders_table.sql`

```sql
CREATE TABLE orders (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    customer_id BIGINT,
    product VARCHAR(255),
    price NUMERIC(38, 2),
    status VARCHAR(255)
);
```

### Notification Database Migration

`V1__create_notifications_table.sql`

```sql
CREATE TABLE notifications (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    order_id BIGINT,
    customer_id BIGINT,
    message VARCHAR(255)
);
```

The following configuration is used in both applications:

```properties
spring.flyway.enabled=true
spring.jpa.hibernate.ddl-auto=validate
spring.jpa.show-sql=true
```

Flyway creates and manages the database schema.

Hibernate validates whether the existing database schema is compatible with the entity mappings.

Unlike `ddl-auto=update`, this approach does not rely on Hibernate to automatically modify database tables.

Flyway tracks executed migrations in the `flyway_schema_history` table.

Notice that `notifications.order_id` is not a database foreign key referencing the Order Service database. It represents an identifier received through an event, preserving independent database ownership.

## 10. DTO vs Entity vs Event

One of the most important architectural concepts in this lab is separating data models according to their responsibilities.

| Model | Responsibility |
|---|---|
| Request DTO | Defines the incoming API data contract |
| Entity | Defines the persistence model |
| Event | Defines the data contract shared through Kafka |
| Response DTO | Defines the outgoing API response contract |

### Request DTO

```java
public record CreateOrderRequest(
        Long customerId,
        String product,
        BigDecimal price
) {}
```

The client provides the information required to create an order.

The order ID and initial order status are not included because they are controlled by the application.

### Entity

```java
@Entity
@Table(name = "orders")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long customerId;
    private String product;
    private BigDecimal price;
    private String status;
}
```

The entity represents the data persisted in the Order Service database.

### Event

```java
public record OrderEvent(
        Long orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {}
```

The event represents the information shared with other microservices after an order has been created.

### Field Comparison

| Field | Request DTO | Entity | Event |
|---|---|---|---|
| Order ID | No | Yes | Yes |
| Customer ID | Yes | Yes | Yes |
| Product | Yes | Yes | Yes |
| Price | Yes | Yes | Yes |
| Status | No | Yes | Yes |

### Why Not Publish the Entity Directly?

Publishing a JPA entity to Kafka is technically possible.

However, it couples the event contract to the internal persistence model.

Potential problems include:

- Exposing unnecessary or sensitive database fields.
- Serialization issues involving JPA relationships.
- Lazy-loading problems.
- Unintentional event schema changes when entities are modified.
- Increased coupling between producer and consumer applications.

A dedicated event model allows the producer to explicitly control which information is shared.

Even when an entity and an event contain nearly identical fields, their responsibilities remain different.

This separation is an architectural decision, not a Kafka requirement.

## 11. Order Service Implementation

### 11.1 Kafka Topic Configuration

```java
@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder
                .name("lab06-order-created")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

Topic configuration:

| Property | Value |
|---|---|
| Topic | lab06-order-created |
| Partitions | 3 |
| Replication factor | 1 |

Spring Kafka uses KafkaAdmin to manage the declared topic.

A replication factor of one is sufficient for this single-broker learning environment, but it does not provide broker-level redundancy.

### 11.2 Order Controller

```java
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(
            @RequestBody CreateOrderRequest request
    ) {
        orderService.createOrder(request);
    }
}
```

The controller receives an HTTP request and delegates the business operation to the service layer.

Spring MVC converts the incoming JSON request into a `CreateOrderRequest` object.

The controller does not directly interact with Kafka or PostgreSQL.

### 11.3 Order Repository

```java
public interface OrderRepository
        extends JpaRepository<Order, Long> {
}
```

Spring Data JPA provides standard persistence operations such as `save()`, `findById()`, and `findAll()`.

Only order creation is required in this lab.

### 11.4 Order Service

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderProducer orderProducer;

    public void createOrder(CreateOrderRequest request) {

        Order order = new Order();

        order.setCustomerId(request.customerId());
        order.setProduct(request.product());
        order.setPrice(request.price());
        order.setStatus("CREATED");

        Order savedOrder = orderRepository.save(order);

        OrderEvent event = new OrderEvent(
                savedOrder.getId(),
                savedOrder.getCustomerId(),
                savedOrder.getProduct(),
                savedOrder.getPrice(),
                savedOrder.getStatus()
        );

        orderProducer.sendOrder(event);
    }
}
```

The service coordinates the complete business operation.

Execution flow:

1. Receive the request DTO from the controller.
2. Create an Order entity.
3. Assign the initial business status.
4. Persist the entity using the repository.
5. Obtain the generated order ID.
6. Create an event from the persisted entity.
7. Delegate Kafka publishing to the producer.

The event is created after persistence because it requires the generated order ID.

Manual mapping is used to keep the transformation between models explicit and easy to understand.

### 11.5 Order Producer

```java
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public void sendOrder(OrderEvent event) {
        kafkaTemplate.send(
                "lab06-order-created",
                event.orderId().toString(),
                event
        );
    }
}
```

The producer receives the event created by the service.

It does not receive the original HTTP request DTO or directly access the database.

The `send()` method accepts three arguments:

| Argument | Purpose |
|---|---|
| lab06-order-created | Destination topic |
| event.orderId().toString() | Kafka record key |
| event | Kafka record value |

The database identifier is a Long, while the configured Kafka key type is String. Therefore, the identifier is converted using `toString()`.

Using the order ID as the key helps maintain partition affinity for events associated with the same order when the partition count remains unchanged and the default key-based partitioning behavior is used.

The event is serialized into JSON by the configured JsonSerializer.

## 12. Notification Service Implementation

### 12.1 Event Model

The Notification Service defines its own event model:

```java
public record OrderEvent(
        Long orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {}
```

Kafka transfers serialized data rather than Java class instances.

Therefore, the producer and consumer can define separate Java classes with compatible event structures.

The consumer does not require access to the Order Service entity.

### 12.2 Notification Entity

```java
@Entity
@Table(name = "notifications")
@Getter
@Setter
@NoArgsConstructor
public class Notification {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long orderId;
    private Long customerId;
    private String message;
}
```

The notification entity contains only the information required by the Notification Service.

It does not duplicate the complete Order entity.

### 12.3 Notification Repository

```java
public interface NotificationRepository
        extends JpaRepository<Notification, Long> {
}
```

The repository persists notification records in the Notification Service database.

### 12.4 Notification Service

```java
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final NotificationRepository notificationRepository;

    public void createNotification(OrderEvent event) {

        Notification notification = new Notification();

        notification.setOrderId(event.orderId());
        notification.setCustomerId(event.customerId());
        notification.setMessage(
                "Your order has been created successfully."
        );

        notificationRepository.save(notification);
    }
}
```

The service transforms an incoming event into a local persistence entity.

It independently decides which data should be stored.

This lab creates notification records only. It does not integrate with an actual email, SMS, or push notification provider.

### 12.5 Kafka Consumer

```java
@Component
@RequiredArgsConstructor
public class OrderConsumer {

    private final NotificationService notificationService;

    @KafkaListener(topics = "lab06-order-created")
    public void receiveOrder(OrderEvent event) {
        notificationService.createNotification(event);
    }
}
```

Spring Kafka automatically invokes the listener method when a compatible event is consumed from the subscribed topic.

The listener delegates business logic to the Notification Service.

The Notification Service does not need a REST controller for this operation because its entry point is a Kafka listener rather than an HTTP endpoint.

## 13. Application Configuration

### Order Service

```properties
spring.application.name=lab06-order-service
server.port=8081

spring.datasource.url=jdbc:postgresql://localhost:5433/order_db
spring.datasource.username=postgres
spring.datasource.password=postgres

spring.jpa.hibernate.ddl-auto=validate
spring.jpa.show-sql=true
spring.flyway.enabled=true

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer
```

### Notification Service

```properties
spring.application.name=lab06-notification-service
server.port=8082

spring.datasource.url=jdbc:postgresql://localhost:5434/notification_db
spring.datasource.username=postgres
spring.datasource.password=postgres

spring.jpa.hibernate.ddl-auto=validate
spring.jpa.show-sql=true
spring.flyway.enabled=true

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.consumer.group-id=lab06-notification-group
spring.kafka.consumer.auto-offset-reset=earliest

spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer

spring.kafka.consumer.properties.spring.json.trusted.packages=com.kafkalab.notification.event
spring.kafka.consumer.properties.spring.json.value.default.type=com.kafkalab.notification.event.OrderEvent
spring.kafka.consumer.properties.spring.json.use.type.headers=false
```

### Configuration Responsibilities

Docker Compose defines and starts infrastructure containers.

Spring Boot application configuration defines how each application connects to that infrastructure.

Although both configurations can use YAML syntax, they serve different purposes.

The consumer uses its own OrderEvent class as the deserialization target instead of relying on the producer's Java class name.

## 14. End-to-End Data Flow

The complete data transformation process is:

```text
HTTP JSON
    |
    v
CreateOrderRequest
    |
    v
Order Entity
    |
    v
Order Database
    |
    v
OrderEvent
    |
    v
JSON Serialization
    |
    v
Kafka Topic
    |
    v
JSON Deserialization
    |
    v
Consumer OrderEvent
    |
    v
Notification Entity
    |
    v
Notification Database
```

Each transformation represents a different architectural responsibility.

The same business information can exist in different models without requiring the services to share persistence classes.

## 15. Testing the Application

### Step 1 — Start Infrastructure

```bash
docker compose up -d
```

### Step 2 — Start Both Applications

Run:

- Lab 06 OrderServiceApplication
- Lab 06 NotificationServiceApplication

Stop applications from previous labs if they are using the same HTTP ports.

### Step 3 — Create an Order

Send the following request using Postman:

```http
POST http://localhost:8081/orders
Content-Type: application/json
```

Request body:

```json
{
    "customerId": 5,
    "product": "monitor",
    "price": 25000
}
```

The application generates the order ID and assigns the CREATED status.

### Step 4 — Inspect Kafka

Open Kafka UI:

```text
http://localhost:8080
```

Navigate to:

```text
Topics → lab06-order-created → Messages
```

An observed event from the Monitor order contained the generated order ID and submitted order information.

Example event:

```json
{
    "orderId": 1,
    "customerId": 5,
    "product": "monitor",
    "price": 25000,
    "status": "CREATED"
}
```

Kafka record key:

```text
1
```

The generated ID is now obtained from PostgreSQL rather than supplied by the HTTP client.

### Step 5 — Verify Order Database

```bash
docker exec -it kafka-lab-order-db psql -U postgres -d order_db -c "SELECT * FROM orders;"
```

The order should exist in the Order Service database.

### Step 6 — Verify Notification Database

```bash
docker exec -it kafka-lab-notification-db psql -U postgres -d notification_db -c "SELECT * FROM notifications;"
```

A successfully processed event should produce a corresponding notification record.

### Observed Test Results

During practical testing:

- The Monitor order was successfully persisted.
- Its event was visible in the Lab 06 Kafka topic.
- The Notification database initially contained no records because the consumer subscribed to an incorrect topic.
- After correcting the listener subscription, the previously published Monitor event was consumed.
- A subsequent Phone order was also processed.
- Notification records were successfully created for both orders.

This scenario verified the complete event-driven persistence workflow.

## 16. Troubleshooting: Null Order ID

An error encountered during development was:

```text
java.lang.NullPointerException:
Cannot invoke "java.lang.Long.toString()"
because the return value of
"com.kafkalab.order.event.OrderEvent.orderId()" is null
```

The stack trace identified the application call sequence:

```text
OrderProducer.sendOrder
OrderService.createOrder
OrderController.createOrder
```

### Root Cause

An earlier version of the controller accepted OrderEvent directly from the HTTP request.

The request body did not contain an order ID.

The service forwarded the event without first persisting an Order entity.

Consequently, the producer attempted to convert a null identifier into a String.

### Resolution

The corrected implementation:

1. Accepts CreateOrderRequest in the controller.
2. Creates an Order entity in the service.
3. Persists the entity.
4. Obtains the generated identifier.
5. Constructs OrderEvent.
6. Publishes the event.

### Debugging Lesson

When investigating an exception:

- Identify the exception type.
- Read the exception message.
- Locate the first relevant application class and line number.
- Follow the method call sequence through the stack trace.
- Determine where the invalid data originated.

The line that throws an exception is not necessarily the location where the underlying problem was introduced.

In this case, the producer exposed the problem, but the incorrect data flow originated in the controller and service.

## 17. Troubleshooting: Incorrect Topic Subscription

Another practical issue occurred when the Notification Service subscribed to a topic belonging to a previous lab.

Observed behavior:

| Component | Result |
|---|---|
| HTTP request | Successful |
| Order database | Record created |
| Kafka topic | Event published |
| Notification database | No record |

The producer and database operations were functioning correctly.

However, the consumer was not subscribed to the topic receiving the event.

The listener subscription was corrected to:

```java
@KafkaListener(topics = "lab06-order-created")
```

After restarting the corrected consumer, the previously published Monitor event was processed.

This demonstrates that successful event publication does not automatically guarantee successful event consumption.

When debugging Kafka-based applications, verify:

- Producer topic name.
- Consumer topic subscription.
- Consumer group configuration.
- Serialization and deserialization compatibility.
- Listener execution.
- Downstream database operations.

## 18. Event Retention and Delayed Consumption

Kafka retains records independently of whether a consumer is currently processing them.

Consider the scenario observed in this lab:

```text
1. Monitor order is created.
2. Order Service saves the order.
3. Order Service publishes the event.
4. Notification Service listens to an incorrect topic.
5. Monitor event remains in Kafka.
6. Consumer subscription is corrected.
7. Monitor event is consumed.
8. Notification record is created.
9. A new Phone order is processed.
```

The Monitor order did not need to be submitted again.

This behavior demonstrates temporal decoupling between producer and consumer applications.

A consumer can process previously published events as long as those records are still available under the topic's retention policy and its offset position allows them to be read.

### Offset Reset Configuration

```properties
spring.kafka.consumer.auto-offset-reset=earliest
```

The earliest strategy starts consumption from the earliest available offset when the consumer group does not have a valid committed offset for a partition.

It does not force the consumer to reread every record after every application restart.

If a valid committed offset exists, the consumer normally resumes from that position.

The exact previous committed offsets were not inspected during this test. However, delayed consumption of the Monitor event was successfully observed.

## 19. Kafka Listener Design Patterns

The following design alternatives were discussed conceptually. They are not additional implementations in this lab.

### Pattern 1 — One Listener, Multiple Related Operations

When every event should trigger multiple related operations, a single listener can delegate them to the service layer.

```java
@KafkaListener(topics = "order-created")
public void receiveOrder(OrderEvent event) {
    notificationService.createNotification(event);
    notificationService.logOrder(event);
}
```

Both operations are invoked for each consumed event, provided the first operation completes successfully.

In a larger application, orchestration can be moved into a dedicated service method to keep the listener thin.

A failure between operations may cause partially completed processing. Retry and idempotency strategies must therefore be considered.

### Pattern 2 — Different Topics, Different Listeners

Different business events can be processed by dedicated listener methods.

```java
@KafkaListener(topics = "order-created")
public void receiveCreatedOrder(OrderCreatedEvent event) {
    notificationService.createNotification(event);
}

@KafkaListener(topics = "order-cancelled")
public void receiveCancelledOrder(OrderCancelledEvent event) {
    notificationService.cancelNotification(event);
}
```

This approach is useful when different business events require different processing logic.

A microservice is not limited to one Kafka listener.

### Pattern 3 — Same Topic, Same Consumer Group

Consider two listeners with different responsibilities:

```java
@KafkaListener(
        topics = "order-created",
        groupId = "notification-group"
)
public void createNotification(OrderEvent event) {
    notificationService.createNotification(event);
}

@KafkaListener(
        topics = "order-created",
        groupId = "notification-group"
)
public void printOrder(OrderEvent event) {
    System.out.println(event);
}
```

This is generally an incorrect design if every event must trigger both operations.

The listeners belong to the same consumer group and share partition assignments.

Kafka does not distribute records according to Java method responsibilities.

Some records may reach the notification listener, while others may reach the printing listener.

The same consumer group should normally represent equivalent processing responsibilities when used for workload distribution.

### Pattern 4 — Same Topic, Different Consumer Groups

Independent business responsibilities can use different consumer groups.

```java
@KafkaListener(
        topics = "order-created",
        groupId = "notification-group"
)
public void receiveOrder(OrderEvent event) {
    notificationService.createNotification(event);
}

@KafkaListener(
        topics = "order-created",
        groupId = "analytics-group"
)
public void analyzeOrder(OrderEvent event) {
    analyticsService.analyze(event);
}
```

Each group maintains independent offsets and can consume the same retained records independently.

In a microservice architecture, these listeners would commonly belong to separate services.

```mermaid
flowchart TD
    Kafka[order-created]
    Kafka --> Notification[Notification Group]
    Kafka --> Analytics[Analytics Group]
    Kafka --> Stock[Stock Group]

    Notification --> NotificationDB[(Notification DB)]
    Analytics --> AnalyticsDB[(Analytics DB)]
    Stock --> StockDB[(Stock DB)]
```

### Listener Design Decision Guide

| Requirement | Recommended Approach |
|---|---|
| Multiple related operations for every event | Single listener with service orchestration |
| Different business event types | Dedicated listeners or explicit event-type dispatch |
| Independent processing responsibilities | Different consumer groups |
| Increase processing capacity | Same group with concurrency or multiple instances |
| Independent failure and retry behavior | Separate processing pipelines where appropriate |

The current lab uses a single listener because the Notification Service has one processing responsibility.

## 20. Asynchronous Communication

In synchronous HTTP communication, a service generally waits for another service to respond before continuing its operation.

In this architecture, the Order Service publishes an event without directly waiting for the Notification Service to complete its database operation.

This reduces runtime coupling between the applications.

### Benefits

- Independent service execution.
- Delayed event processing.
- Independent consumer scaling.
- Reduced direct service dependencies.
- Improved tolerance of temporary consumer unavailability.

However, asynchronous communication does not automatically guarantee successful processing.

Broker availability, event retention, offset management, error handling, and delivery guarantees still need to be considered.

## 21. Eventual Consistency

The two databases are not updated as part of a single shared transaction.

An order may already exist in the Order database while its corresponding notification record has not yet been created.

```text
Time T1: Order persisted
Time T2: Event published
Time T3: Event consumed
Time T4: Notification persisted
```

Between these operations, the system may temporarily be in an incomplete business state.

Eventual consistency describes an architecture in which related state changes converge over time through successful asynchronous processing.

The current lab illustrates this model but does not guarantee convergence under every failure condition.

## 22. Database and Kafka Dual-Write Problem

The following is a theoretical production concern, not a failure scenario tested in this lab.

Consider the Order Service implementation:

```java
Order savedOrder = orderRepository.save(order);

orderProducer.sendOrder(event);
```

Database persistence and Kafka publishing are separate operations.

A possible failure scenario is:

```text
1. Database insert succeeds.
2. Kafka publishing fails.
3. Order exists in PostgreSQL.
4. Notification Service never receives the event.
```

The database and Kafka may become inconsistent.

Additionally, KafkaTemplate.send() returns an asynchronous result. The current implementation does not explicitly inspect that result.

A successful HTTP response therefore does not guarantee that Kafka publishing or downstream event processing has completed successfully.

Adding `@Transactional` to the service method alone does not automatically create an atomic transaction across PostgreSQL and Kafka.

### Transactional Outbox Pattern

A common solution is to persist the business entity and an outbox event in the same local database transaction.

A separate publishing mechanism then forwards pending outbox events to Kafka.

```mermaid
flowchart TD
    Service[Order Service]
    Service --> Transaction[Local Database Transaction]
    Transaction --> Orders[(Orders Table)]
    Transaction --> Outbox[(Outbox Table)]
    Outbox --> Publisher[Outbox Publisher]
    Publisher --> Kafka[Kafka]
```

The outbox pattern improves reliable event publication but still requires appropriate retry and duplicate-processing strategies.

This pattern will be studied in a later lab.

## 23. Duplicate Event Processing

Kafka consumers may process a record more than once under certain failure and offset-commit conditions.

For example:

```text
1. Consumer receives an OrderEvent.
2. Notification record is inserted.
3. Consumer crashes before committing its offset.
4. Consumer restarts.
5. The same event is consumed again.
6. A duplicate notification record may be inserted.
```

The current Notification Service does not implement duplicate detection.

Possible solutions include:

- Unique event identifiers.
- Processed-event tables.
- Database uniqueness constraints.
- Idempotent business operations.

Producer idempotence alone does not prevent duplicate consumer-side database operations.

Consumer idempotency will be covered in a dedicated lab.

## 24. Consumer Failure Handling

Another theoretical scenario occurs when the Notification Service receives an event but cannot complete its database operation.

Possible causes include:

- Temporary database unavailability.
- Network failures.
- Invalid event data.
- Database constraint violations.
- Unexpected application exceptions.

A production-oriented Kafka application should define how these failures are handled.

Common mechanisms include:

- Retry policies.
- Fixed or exponential backoff.
- Retryable and non-retryable exception classification.
- Dead Letter Topics.
- Monitoring and alerting.

These mechanisms are intentionally deferred to subsequent labs.

## 25. Current Implementation Limitations

This lab focuses on database integration and event-driven communication rather than production-grade reliability.

The following features are intentionally outside its implementation scope:

- Request validation.
- Complete CRUD operations.
- Dedicated response DTOs.
- Automated integration tests.
- Actual email or SMS delivery.
- Custom retry policies.
- Dead Letter Topic configuration.
- Consumer idempotency.
- Explicit producer result handling.
- Transactional Outbox implementation.
- Distributed transaction coordination.
- Production security configuration.
- Multi-broker fault tolerance.

The absence of these features should not be interpreted as a recommendation to omit them in production applications.

## 26. Practical vs Theoretical Coverage

| Topic | Coverage |
|---|---|
| PostgreSQL integration | Implemented |
| Flyway migrations | Implemented |
| Database per Service | Implemented |
| DTO, Entity, Event separation | Implemented |
| Event publishing after persistence | Implemented |
| Consumer-side persistence | Implemented |
| End-to-end order processing | Tested |
| Incorrect topic subscription | Observed and resolved |
| Delayed consumption | Observed |
| Earliest offset reset behavior | Explained through the observed scenario |
| Multiple listener design patterns | Theoretical |
| Eventual consistency | Conceptual |
| Dual-write problem | Theoretical |
| Transactional Outbox | Theoretical |
| Consumer idempotency | Theoretical |
| Retry and Dead Letter Topics | Theoretical |

## 27. Key Takeaways

- A microservice owns its persistence model and database.
- Kafka enables asynchronous communication without direct service-to-service method calls.
- Request DTOs, entities, and events serve different architectural responsibilities.
- Events should represent the information that other services need, rather than expose internal persistence models.
- A Kafka listener acts as an application entry point for consumed events.
- Business logic should remain separated from Kafka infrastructure code.
- A consumer can process previously published records after becoming available.
- Consumer groups should be designed according to processing responsibilities.
- Database persistence and Kafka publication are separate operations that introduce consistency challenges.
- Reliable event-driven systems require explicit failure handling and idempotency strategies.

## 28. Conclusion

This lab extends basic Kafka producer-consumer communication into a database-backed event-driven microservice architecture.

The Order Service persists business data and publishes an event, while the Notification Service independently consumes the event and persists its own data.

Practical testing demonstrated both successful event processing and recovery from an incorrect consumer topic subscription.

The next stage focuses on reliability, including offset management, retry mechanisms, Dead Letter Topics, and idempotent event processing.

These concepts build upon the architecture established in this lab.