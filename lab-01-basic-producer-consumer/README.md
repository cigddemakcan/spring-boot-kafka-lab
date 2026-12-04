# Lab 01 — Basic Producer & Consumer

## 1. Objective

The purpose of this lab is to understand the fundamentals of Apache Kafka by implementing asynchronous communication between two independent Spring Boot microservices.

In this lab, we will learn:

- How Kafka producers and consumers work.
- How to create a Kafka topic programmatically.
- How to publish and consume String records.
- How to configure Kafka in Spring Boot.
- How Kafka stores records when a consumer is unavailable.
- How to inspect Kafka records using Kafka UI.

## 2. Core Concepts

### What is Apache Kafka?

Apache Kafka is a distributed event streaming platform that allows applications to publish, store, and consume streams of records.

In a microservice architecture, Kafka enables services to communicate asynchronously without requiring direct HTTP communication between them.

### Producer

A producer is an application that publishes records to Kafka topics.

In this lab, Order Service acts as the producer. When an HTTP request is received, it publishes the product name to Kafka.

### Consumer

A consumer is an application that reads and processes records from Kafka topics.

Notification Service acts as the consumer in this lab. It receives the published product name and prints it to the application console.

### Broker

A broker is a Kafka server responsible for receiving, storing, and serving records.

Producers and consumers communicate with Kafka brokers rather than communicating directly with each other.

This lab uses a single Kafka broker running inside a Docker container.

### Topic

A topic is a named logical channel where Kafka records are stored.

The topic used in this lab is:

`lab01-order-created`

Producers publish records to this topic, and consumers subscribe to it.

### Partition

A topic is divided into one or more partitions.

Each partition stores records in an ordered sequence. Partitions allow Kafka to distribute data and support parallel processing.

This lab uses a single partition to keep the communication flow simple.

### Offset

An offset is the position of a record within a partition.

Kafka uses offsets to track consumer group progress. Consuming a record does not immediately remove it from Kafka.

### Consumer Group

A consumer group represents one or more consumers working together to consume records.

Notification Service belongs to the following consumer group:

`lab01-notification-group`

Kafka tracks committed offsets separately for each consumer group.

### Serialization and Deserialization

Kafka stores and transfers records as bytes.

- Serialization converts application data into bytes before publishing.
- Deserialization converts received bytes back into application data.

Since this lab uses String values, we use `StringSerializer` and `StringDeserializer`.

## 3. Architecture

```text
                 HTTP POST
                     |
                     v
             +---------------+
             | Order Service |
             |     :8081     |
             +---------------+
                     |
                Controller
                     |
                  Service
                     |
                  Producer
                     |
                     v
        +--------------------------+
        |       Kafka Broker       |
        |          :9092           |
        |                          |
        |   lab01-order-created    |
        |      Partition 0         |
        +--------------------------+
                     |
                     v
          +----------------------+
          | Notification Service |
          |        :8082         |
          +----------------------+
                     |
                  Consumer
                     |
                Console Output
```

Order Service and Notification Service do not communicate directly.

Kafka acts as an intermediary that stores records and makes them available to consumers.

## 4. Technologies

| Technology | Version |
|---|---|
| Java | 21 |
| Spring Boot | 3.5.0 |
| Apache Kafka | 4.0.0 |
| Spring for Apache Kafka | Spring Boot managed |
| Maven | Multi-module project |
| Docker Compose | Infrastructure |
| Kafka UI | 0.7.2 |

## 5. Project Structure

```text
lab-01-basic-producer-consumer/
├── order-service/
│   ├── src/main/
│   │   ├── java/com/kafkalab/order/
│   │   │   ├── config/
│   │   │   │   └── KafkaConfig.java
│   │   │   ├── controller/
│   │   │   │   └── OrderController.java
│   │   │   ├── producer/
│   │   │   │   └── OrderProducer.java
│   │   │   ├── service/
│   │   │   │   └── OrderService.java
│   │   │   └── OrderServiceApplication.java
│   │   └── resources/
│   │       └── application.properties
│   └── pom.xml
├── notification-service/
│   ├── src/main/
│   │   ├── java/com/kafkalab/notification/
│   │   │   ├── consumer/
│   │   │   │   └── OrderConsumer.java
│   │   │   └── NotificationServiceApplication.java
│   │   └── resources/
│   │       └── application.properties
│   └── pom.xml
└── README.md
```

## 6. Implementation

### 6.1. Kafka Dependency

Both microservices use the Spring Kafka dependency.

```xml
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

Spring Kafka provides the necessary abstractions for publishing and consuming Kafka records.

### 6.2. Topic Configuration

```java
@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder
                .name("lab01-order-created")
                .partitions(1)
                .replicas(1)
                .build();
    }
}
```

The `NewTopic` bean defines the topic configuration.

Spring Boot automatically configures a `KafkaAdmin` that can create the declared topic on the Kafka broker during application startup.

| Configuration | Description |
|---|---|
| name | Unique topic name |
| partitions(1) | Creates one partition |
| replicas(1) | Uses a replication factor of one |

A replication factor of one means that the partition has only one replica, including the leader. This configuration does not provide broker-level fault tolerance.

### 6.3. Order Producer

```java
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void sendOrder(String product) {
        kafkaTemplate.send("lab01-order-created", product);
    }
}
```

`KafkaTemplate` is a Spring Kafka abstraction used to publish records to Kafka.

```java
KafkaTemplate<String, String>
```

The first generic parameter represents the key type, while the second represents the value type.

In this lab, only the value is provided. Therefore, records are published without an explicit key.

The `send()` method publishes records asynchronously and returns a future containing the publishing result.

### 6.4. Order Service

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderProducer orderProducer;

    public void createOrder(String product) {
        orderProducer.sendOrder(product);
    }
}
```

The service layer coordinates the order creation flow.

Kafka publishing is delegated to a separate producer component to keep business logic and messaging responsibilities separate.

This lab simulates order creation without database persistence.

### 6.5. Order Controller

```java
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(@RequestParam String product) {
        orderService.createOrder(product);
    }
}
```

The controller provides an HTTP endpoint that triggers Kafka publishing.

Example request:

```http
POST /orders?product=Laptop
```

The product parameter is passed through the service layer to the producer.

The endpoint returns an empty response body because its return type is `void`.

### 6.6. Order Consumer

```java
@Component
public class OrderConsumer {

    @KafkaListener(topics = "lab01-order-created")
    public void receiveOrder(String product) {
        System.out.println("Received order: " + product);
    }
}
```

The `@KafkaListener` annotation allows a method to receive records from a Kafka topic.

Spring Kafka automatically invokes the `receiveOrder()` method when a record is consumed.

The `product` parameter contains the deserialized record value.

The consumer prints the received value to the console. It does not send an actual email, SMS, or notification.

## 7. Application Configuration

### Order Service

```properties
spring.application.name=lab01-order-service
server.port=8081

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer
```

| Property | Description |
|---|---|
| bootstrap-servers | Initial Kafka broker connection address |
| key-serializer | Converts String keys into bytes |
| value-serializer | Converts String values into bytes |

### Notification Service

```properties
spring.application.name=lab01-notification-service
server.port=8082

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.consumer.group-id=lab01-notification-group
spring.kafka.consumer.auto-offset-reset=earliest

spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.StringDeserializer
```

| Property | Description |
|---|---|
| group-id | Identifies the consumer group |
| auto-offset-reset | Determines the starting position when no valid committed offset exists |
| key-deserializer | Converts key bytes into String values |
| value-deserializer | Converts value bytes into String values |

The `earliest` configuration allows a consumer group without a valid committed offset to start reading from the earliest available record.

It does not mean that the consumer reads every record again whenever the application restarts.

## 8. Running the Lab

### Step 1 — Start Kafka Infrastructure

Run the following command from the root directory:

```bash
docker compose up -d
```

Verify the running containers:

```bash
docker compose ps
```

### Step 2 — Start Microservices

Run both Spring Boot applications using IntelliJ IDEA:

- `OrderServiceApplication`
- `NotificationServiceApplication`

### Step 3 — Access Services

| Component | Address |
|---|---|
| Order Service | http://localhost:8081 |
| Notification Service | http://localhost:8082 |
| Kafka Broker | localhost:9092 |
| Kafka UI | http://localhost:8080 |

## 9. Test Scenarios

### Scenario 1 — Basic Producer and Consumer Communication

Start both microservices and send the following request using Postman:

```http
POST http://localhost:8081/orders?product=Laptop
```

Expected consumer output:

```text
Received order: Laptop
```

**Learning outcome:** A producer can publish data to Kafka, and a subscribed consumer can receive it asynchronously.

### Scenario 2 — Publishing Multiple Records

Send multiple requests:

```http
POST http://localhost:8081/orders?product=Laptop
POST http://localhost:8081/orders?product=Telefon
POST http://localhost:8081/orders?product=Tablet
```

Each successfully published request creates a separate Kafka record.

Expected consumer output:

```text
Received order: Laptop
Received order: Telefon
Received order: Tablet
```

**Learning outcome:** A topic can store multiple independent records.

### Scenario 3 — Inspecting Records with Kafka UI

Open Kafka UI:

```text
http://localhost:8080
```

Navigate to:

```text
Topics → lab01-order-created → Messages
```

Example record representation:

| Partition | Offset | Key | Value |
|---|---|---|---|
| 0 | 0 | null | Laptop |
| 0 | 1 | null | Telefon |
| 0 | 2 | null | Tablet |

The actual offsets depend on previously published records.

**Learning outcome:** Kafka stores records independently of whether they have already been consumed.

### Scenario 4 — Publishing While the Consumer Is Offline

Stop Notification Service while keeping Order Service and Kafka running.

Send the following requests:

```http
POST http://localhost:8081/orders?product=Mouse
POST http://localhost:8081/orders?product=Klavye
```

Inspect the topic using Kafka UI.

The new records should be available even though Notification Service is not running.

```text
Order Service → Kafka → Notification Service (Offline)
```

**Learning outcome:** Producers do not require consumers to be running when publishing records.

### Scenario 5 — Restarting the Consumer

Restart Notification Service using the same consumer group.

Assuming previously consumed offsets were successfully committed and the new records are still retained, the consumer resumes from its committed position.

Expected output:

```text
Received order: Mouse
Received order: Klavye
```

**Learning outcome:** Kafka allows consumers to resume processing retained records after temporary downtime.

## 10. Synchronous vs. Asynchronous Communication

### Synchronous Communication

```text
Order Service ──HTTP Request──> Notification Service
              <──Response─────
```

The calling service waits for a response. If the receiving service is unavailable, the request may fail or time out.

### Asynchronous Communication

```text
Order Service ──> Kafka ──> Notification Service
```

Order Service publishes a record to Kafka without waiting for Notification Service to process it.

Notification Service can consume the record independently.

| Synchronous | Asynchronous |
|---|---|
| Direct request-response communication | Broker-mediated communication |
| Caller waits for a response | Producer does not wait for consumer processing |
| Receiver generally needs to be available | Consumer can temporarily be offline |
| Immediate response | Independent processing |

Kafka reduces direct runtime dependencies between microservices, although producers still depend on Kafka for successful publishing.

## 11. Lab Scope and Limitations

This lab intentionally focuses on basic Kafka communication.

The following features are outside its scope:

- Database persistence
- JSON event serialization
- Multiple partitions
- Advanced offset management
- Retry mechanisms
- Dead Letter Topics
- Idempotency
- Producer delivery confirmation
- Kafka transactions

The producer does not inspect the result returned by `KafkaTemplate.send()`. Therefore, an HTTP 200 response alone does not guarantee successful Kafka publishing.

These topics will be introduced progressively in subsequent labs.

## 12. Key Takeaways

- Kafka enables asynchronous communication between independent microservices.
- Producers publish records to topics.
- Consumers subscribe to topics and process records.
- Topics consist of one or more partitions.
- Offsets identify record positions within partitions.
- KafkaTemplate simplifies record publishing in Spring Boot.
- KafkaListener enables automatic record consumption.
- Kafka retains records independently of consumer availability, subject to retention policies.
- Producers and consumers do not need to run simultaneously.

## Next Lab

**Lab 02 — Key & Value**

The next lab introduces record keys, key-based partition selection, partition distribution, and ordering guarantees.