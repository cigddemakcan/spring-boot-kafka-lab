# Lab 02 — Key & Value, Partitioning and Ordering

## 1. Objective

The purpose of this lab is to understand how Kafka record keys influence partition selection, data distribution, and ordering guarantees.

Unlike Lab 01, where records were published without explicit keys, this lab introduces key-based publishing and a topic with multiple partitions.

In this lab, we will learn:

- How Kafka record keys and values work.
- How to publish records with explicit keys.
- How Kafka selects a partition.
- Why related events should use the same key.
- How ordering works within partitions.
- How to access record metadata using `ConsumerRecord`.
- How to observe partition distribution and offsets.

## 2. Business Scenario

Consider an e-commerce application where an order goes through several stages:

1. The order is created.
2. The payment is completed.
3. The order is shipped.

These events represent different stages of the same order lifecycle.

Processing the `SHIPPED` event before the `CREATED` event could lead to inconsistent application state.

To preserve the relative ordering of events belonging to the same order, we use the order ID as the Kafka record key.

| Key | Value |
|---|---|
| 101 | CREATED |
| 101 | PAID |
| 101 | SHIPPED |
| 102 | CREATED |
| 103 | CREATED |

The key identifies the related business entity, while the value represents the event data.

## 3. Core Concepts

### 3.1. Kafka Record

A Kafka record consists of several components.

| Component | Description |
|---|---|
| Key | Optional identifier used for partition selection |
| Value | Actual application data |
| Topic | Logical destination of the record |
| Partition | Partition containing the record |
| Offset | Position of the record within its partition |
| Timestamp | Time information associated with the record |
| Headers | Optional additional metadata |

A record key is not required. Kafka supports records with null keys.

A key does not have to be unique. Multiple records can have the same key.

### 3.2. Key

A key is an optional part of a Kafka record that can be used to control partition distribution.

Common business keys include:

- Order ID
- Customer ID
- Product ID
- Payment ID
- Account ID

In this lab, the order ID is used as the key.

```java
String orderId = "101";
```

Using a meaningful business identifier allows related events to be routed to the same partition under the default key-based partitioning behavior.

### 3.3. Value

The value contains the actual information being published.

In this lab, the value represents the order status.

```java
String status = "CREATED";
```

Kafka values can represent different data formats, including:

- Strings
- JSON objects
- Avro records
- Protocol Buffers
- Binary data

Kafka itself stores record keys and values as bytes. Serializers and deserializers handle the conversion between application objects and byte representations.

This lab uses String values. Structured JSON events will be introduced in Lab 04.

### 3.4. Partition

A partition is an ordered, append-only log within a Kafka topic.

A topic can contain multiple partitions to support scalability and parallel processing.

In Lab 01, the topic contained a single partition.

In Lab 02, the topic contains three partitions.

```text
lab02-order-events
├── Partition 0
├── Partition 1
└── Partition 2
```

Each partition maintains its own sequence of offsets.

Partitions are not intended to represent different business operations. Instead, they divide the records of a topic into separate ordered logs.

### 3.5. Partition Selection

When a producer publishes a record without explicitly specifying a partition, the producer determines the destination partition.

For records with a non-null key, Kafka's default key-based partitioning behavior uses a hash of the serialized key.

A simplified representation is:

```text
partition = positiveHash(serializedKey) % partitionCount
```

Kafka's standard keyed partition selection uses the Murmur2 hash algorithm.

With a fixed partition count and consistent key serialization, records with the same key are routed to the same partition.

For records without keys, the default producer behavior generally uses sticky partition selection to improve batching efficiency.

A custom partitioner or an explicitly specified partition can change this behavior.

### 3.6. Same Key vs. Different Keys

Records with the same key are routed to the same partition under the default keyed partitioning behavior, assuming the partition count remains unchanged.

Different keys, however, are not guaranteed to be routed to different partitions.

For example:

```text
Key 101 → Partition 1
Key 102 → Partition 0
Key 103 → Partition 1
```

This is possible because multiple keys can produce the same partition assignment.

The number of unique keys can be much larger than the number of available partitions.

### 3.7. Ordering Guarantee

Kafka guarantees record ordering within an individual partition.

It does not guarantee global ordering across all partitions of a topic.

For example:

```text
Partition 0:
Offset 0 → Order 102 CREATED
Offset 1 → Order 102 PAID

Partition 1:
Offset 0 → Order 101 CREATED
Offset 1 → Order 101 PAID
Offset 2 → Order 101 SHIPPED

Partition 2:
Offset 0 → Order 103 CREATED
```

The consumer can read the records of Order 101 in their partition order.

However, Kafka does not guarantee a global processing order between Order 101, Order 102, and Order 103.

Using the same key helps preserve the relative order of related events. Applications must also publish events in the intended order and avoid introducing reordering during processing.

### 3.8. Offset

An offset identifies a record's position within a specific partition.

Offsets are partition-specific, not topic-wide.

For example:

```text
Partition 0 → Offset 0
Partition 1 → Offset 0
Partition 2 → Offset 0
```

All three offsets are valid because they belong to different partitions.

A record can be identified within a Kafka cluster by its topic, partition, and offset.

### 3.9. ConsumerRecord

`ConsumerRecord<K, V>` is a built-in class provided by the Apache Kafka client library.

```java
import org.apache.kafka.clients.consumer.ConsumerRecord;
```

It represents a consumed Kafka record together with its metadata.

Unlike a listener that receives only the deserialized value, a listener using `ConsumerRecord` can access the complete record information.

```java
ConsumerRecord<String, String>
```

The first generic parameter represents the key type.

The second generic parameter represents the value type.

No custom Java record or DTO is required to access this information.

## 4. Architecture

```text
                    HTTP POST
                        |
                        v
               +----------------+
               | Order Service  |
               |     :8081      |
               +----------------+
                        |
                   Controller
                        |
                     Service
                        |
                    Producer
                        |
                 Key and Value
                        |
                        v
        +--------------------------------+
        |          Kafka Broker          |
        |             :9092              |
        |                                |
        |      lab02-order-events        |
        |                                |
        |  Partition 0  Partition 1      |
        |  Partition 2                   |
        +--------------------------------+
                        |
                        v
             +----------------------+
             | Notification Service |
             |        :8082         |
             +----------------------+
                        |
                    Consumer
                        |
                 ConsumerRecord
                        |
                  Console Output
```

Order Service publishes records containing an order ID and an order status.

Notification Service consumes these records and accesses their keys, values, partitions, and offsets.

Both services remain independent and communicate through Kafka.

## 5. Technologies

| Technology | Version |
|---|---|
| Java | 21 |
| Spring Boot | 3.5.0 |
| Apache Kafka | 4.0.0 |
| Spring for Apache Kafka | Spring Boot managed |
| Maven | Multi-module project |
| Docker Compose | Shared infrastructure |
| Kafka UI | 0.7.2 |

## 6. Project Structure

```text
lab-02-key-value/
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

Lab 02 reuses the shared Kafka infrastructure from the root project.

Both microservices are independent Maven modules with unique artifact IDs:

- `lab02-order-service`
- `lab02-notification-service`

## 7. Implementation

### 7.1. Topic Configuration

**Order Service — KafkaConfig.java**

```java
@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder
                .name("lab02-order-events")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

The topic contains three partitions to demonstrate key-based partition distribution.

| Configuration | Value | Purpose |
|---|---|---|
| Topic name | lab02-order-events | Isolates Lab 02 records |
| Partitions | 3 | Demonstrates partition selection |
| Replication factor | 1 | Supports the single-broker environment |

Multiple partitions allow data distribution and potential parallel consumption.

However, creating multiple partitions does not automatically create multiple consumers.

### 7.2. Order Controller

**Order Service — OrderController.java**

```java
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(
            @RequestParam String orderId,
            @RequestParam String status) {

        orderService.createOrder(orderId, status);
    }
}
```

The controller receives two request parameters:

- `orderId`: The Kafka record key.
- `status`: The Kafka record value.

Example HTTP request:

```http
POST /orders?orderId=101&status=CREATED
```

The controller delegates the request to the service layer.

It does not directly interact with Kafka.

### 7.3. Order Service

**Order Service — OrderService.java**

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderProducer orderProducer;

    public void createOrder(String orderId, String status) {
        orderProducer.sendOrder(orderId, status);
    }
}
```

The service layer coordinates the application flow and delegates Kafka publishing to the producer component.

Separating these responsibilities keeps the messaging implementation independent of the controller and business logic.

This lab simulates order events without database persistence.

### 7.4. Order Producer

**Order Service — OrderProducer.java**

```java
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void sendOrder(String orderId, String status) {
        kafkaTemplate.send(
                "lab02-order-events",
                orderId,
                status
        );
    }
}
```

The `KafkaTemplate` provides several overloaded `send()` methods.

In Lab 01, we used:

```java
kafkaTemplate.send(topic, value);
```

In Lab 02, we use:

```java
kafkaTemplate.send(topic, key, value);
```

The parameters represent:

| Parameter | Example |
|---|---|
| Topic | lab02-order-events |
| Key | 101 |
| Value | CREATED |

The producer serializes the key and value and determines the destination partition using the configured partitioning behavior.

We do not manually calculate or specify the partition number.

### 7.5. Order Consumer

**Notification Service — OrderConsumer.java**

```java
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {

    @KafkaListener(topics = "lab02-order-events")
    public void receiveOrder(
            ConsumerRecord<String, String> record) {

        System.out.println("Key: " + record.key());
        System.out.println("Value: " + record.value());
        System.out.println("Partition: " + record.partition());
        System.out.println("Offset: " + record.offset());
    }
}
```

Spring Kafka automatically invokes the listener method when a record is consumed.

The `ConsumerRecord` parameter is supplied by Spring Kafka. It is not manually created by the application.

The following methods provide access to the consumed record:

| Method | Description |
|---|---|
| `record.key()` | Returns the record key |
| `record.value()` | Returns the record value |
| `record.partition()` | Returns the partition number |
| `record.offset()` | Returns the record offset |
| `record.topic()` | Returns the topic name |
| `record.timestamp()` | Returns the record timestamp |
| `record.headers()` | Returns the record headers |

In Lab 01, the listener received only the value.

```java
public void receiveOrder(String product)
```

In Lab 02, it receives the complete consumed record.

```java
public void receiveOrder(
        ConsumerRecord<String, String> record)
```

This approach is useful when an application needs access to Kafka metadata for debugging, monitoring, logging, or record processing.

## 8. Application Configuration

### 8.1. Order Service

```properties
spring.application.name=lab02-order-service
server.port=8081

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer
```

Both the key and value are Strings.

The key serializer converts the order ID into bytes, while the value serializer converts the order status into bytes.

### 8.2. Notification Service

```properties
spring.application.name=lab02-notification-service
server.port=8082

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.consumer.group-id=lab02-notification-group
spring.kafka.consumer.auto-offset-reset=earliest

spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.StringDeserializer
```

The consumer uses matching deserializers to reconstruct String keys and values.

A separate consumer group is used to isolate Lab 02 consumption from Lab 01.

The `earliest` offset reset policy applies when the consumer group does not have a valid committed offset.

## 9. Running the Lab

### Step 1 — Start Kafka Infrastructure

Run the following command from the root project directory:

```bash
docker compose up -d
```

Verify the containers:

```bash
docker compose ps
```

### Step 2 — Start Microservices

Stop the Lab 01 applications if they are still running, because Lab 02 uses the same application ports.

Run the following applications from the Lab 02 modules:

- `OrderServiceApplication`
- `NotificationServiceApplication`

### Step 3 — Access Services

| Component | Address |
|---|---|
| Order Service | http://localhost:8081 |
| Notification Service | http://localhost:8082 |
| Kafka Broker | localhost:9092 |
| Kafka UI | http://localhost:8080 |

## 10. Test Scenarios

### Scenario 1 — Publishing a Record with a Key

Send the following request:

```http
POST http://localhost:8081/orders?orderId=101&status=CREATED
```

Example consumer output:

```text
Key: 101
Value: CREATED
Partition: 1
Offset: 0
```

The partition and offset values are illustrative. Actual values depend on partition selection and previously published records.

**Learning outcome:** Kafka records can contain both a key and a value, and consumers can access both using `ConsumerRecord`.

### Scenario 2 — Publishing Multiple Records with the Same Key

Send the following requests sequentially:

```http
POST http://localhost:8081/orders?orderId=101&status=CREATED
POST http://localhost:8081/orders?orderId=101&status=PAID
POST http://localhost:8081/orders?orderId=101&status=SHIPPED
```

Example record distribution:

| Key | Value | Partition | Offset |
|---|---|---|---|
| 101 | CREATED | 1 | 0 |
| 101 | PAID | 1 | 1 |
| 101 | SHIPPED | 1 | 2 |

Expected behavior:

- All three records are routed to the same partition.
- Each record receives its own offset.
- Records are stored in their partition append order.

**Learning outcome:** Using the same business key allows related events to be stored within the same ordered partition.

### Scenario 3 — Publishing Records with Different Keys

Send the following requests:

```http
POST http://localhost:8081/orders?orderId=102&status=CREATED
POST http://localhost:8081/orders?orderId=103&status=CREATED
POST http://localhost:8081/orders?orderId=104&status=CREATED
POST http://localhost:8081/orders?orderId=105&status=CREATED
```

An illustrative partition distribution is:

```text
Partition 0:
    Key: 102, Value: CREATED
    Key: 105, Value: CREATED

Partition 1:
    Key: 103, Value: CREATED

Partition 2:
    Key: 104, Value: CREATED
```

Different keys may be assigned to the same or different partitions.

**Learning outcome:** Record keys influence partition distribution, but each unique key does not require a unique partition.

### Scenario 4 — Interleaved Order Events

Publish events belonging to different orders:

```http
POST http://localhost:8081/orders?orderId=201&status=CREATED
POST http://localhost:8081/orders?orderId=202&status=CREATED
POST http://localhost:8081/orders?orderId=201&status=PAID
POST http://localhost:8081/orders?orderId=202&status=PAID
POST http://localhost:8081/orders?orderId=201&status=SHIPPED
POST http://localhost:8081/orders?orderId=202&status=SHIPPED
```

An example distribution is:

```text
Partition 0:
    201 → CREATED
    201 → PAID
    201 → SHIPPED

Partition 1:
    202 → CREATED
    202 → PAID
    202 → SHIPPED

Partition 2:
    Empty
```

The two keys may also be assigned to the same partition.

The important behavior is that events belonging to each individual order remain associated with the same partition under the default keyed partitioning configuration.

**Learning outcome:** Kafka supports independent event sequences for multiple business entities without providing global ordering across partitions.

### Scenario 5 — Inspecting Record Metadata

Open Kafka UI:

```text
http://localhost:8080
```

Navigate to:

```text
Topics → lab02-order-events → Messages
```

Inspect the following fields:

- Key
- Value
- Partition
- Offset
- Timestamp

Compare the stored records with the Notification Service console output.

**Learning outcome:** Kafka metadata can be accessed programmatically through `ConsumerRecord` and inspected visually through Kafka UI.

## 11. Key Design Considerations

### Choosing the Correct Key

The record key should represent the business entity whose related events require ordering.

| Business Scenario | Possible Key |
|---|---|
| Order lifecycle | orderId |
| Payment lifecycle | paymentId |
| Customer activity | customerId |
| Inventory updates | productId |
| Account transactions | accountId |

The correct key depends on the application's consistency and ordering requirements.

### Partition Distribution

Using a wide range of keys can help distribute records across partitions.

However, using the same key for a large proportion of records can create an uneven workload.

For example:

```text
Partition 0: 100 records
Partition 1: 10,000 records
Partition 2: 120 records
```

This situation is commonly referred to as a hot partition.

A hot partition can limit scalability because a disproportionate amount of processing is concentrated in one partition.

### Increasing Partition Count

Increasing the number of partitions can change the partition assignment of existing keys for future records.

Previously published records remain in their original partitions.

Therefore, increasing the partition count requires careful consideration when strict per-key ordering is important.

## 12. Lab 01 vs. Lab 02

| Feature | Lab 01 | Lab 02 |
|---|---|---|
| Topic | lab01-order-created | lab02-order-events |
| Partition count | 1 | 3 |
| Record key | null | Order ID |
| Record value | Product name | Order status |
| Producer method | send(topic, value) | send(topic, key, value) |
| Listener parameter | String | ConsumerRecord |
| Metadata access | Not implemented | Implemented |
| Partition distribution | Single partition | Key-based distribution |
| Main focus | Basic communication | Partitioning and ordering |

## 13. Lab Scope and Limitations

This lab intentionally focuses on Kafka record keys, partition selection, ordering, and metadata access.

The following features are outside its scope:

- Database persistence
- Custom event DTOs
- JSON serialization
- Custom partitioners
- Consumer concurrency
- Advanced consumer group behavior
- Manual offset management
- Retry and error handling
- Idempotent event processing
- Producer delivery confirmation
- Kafka transactions

The order lifecycle is simulated using HTTP request parameters. No business validation or persistent order state is implemented.

The producer does not inspect the asynchronous publishing result. Therefore, an HTTP 200 response alone does not confirm successful record delivery.

The topic uses a replication factor of one and does not provide broker-level fault tolerance.

The test outputs and partition assignments in this document are illustrative expected results.

## 14. Key Takeaways

- Kafka records can contain both a key and a value.
- Keys are optional and do not need to be unique.
- Business identifiers can be used as record keys.
- The default keyed partitioning behavior routes identical serialized keys to the same partition when the partition count remains unchanged.
- Different keys can be assigned to the same partition.
- Kafka guarantees ordering within a partition, not across an entire topic.
- Offsets are independent for each partition.
- `ConsumerRecord` provides access to record data and metadata.
- Multiple partitions enable scalability but do not automatically create parallel consumers.
- Choosing an appropriate key is an important architectural decision in event-driven systems.

## Next Lab

**Lab 03 — Partition, Concurrency & Consumer Groups**

The next lab introduces:

- Multiple consumers
- Consumer group behavior
- Partition assignment
- Consumer concurrency
- Parallel record processing
- Idle consumers
- Independent consumption by different consumer groups

The objective is to understand how Kafka distributes consumption workloads across multiple consumer instances.