# Lab 03 — Consumer Groups, Partitions & Concurrency

## 1. Objective

The objective of this lab is to understand how Apache Kafka distributes records among consumers, enables parallel processing, and allows multiple consumer groups to consume the same data independently.

This lab builds upon Lab 02 by introducing:

- Consumer groups
- Consumer concurrency
- Partition assignment
- Parallel consumption
- Independent consumer group offsets
- Consumer rebalancing
- Consumer scalability

## 2. Business Scenario

In an event-driven e-commerce architecture, the Order Service publishes order status events to Kafka.

The Notification Service consumes these events to handle customer notifications.

As the number of orders increases, a single consumer may become insufficient to process incoming events efficiently.

Kafka addresses this problem by distributing partitions among multiple consumers within the same consumer group.

Additionally, other microservices, such as a Stock Service, may need to consume the same order events independently.

## 3. Core Kafka Concepts

### 3.1 Consumer Group

A consumer group is a collection of consumers that cooperate to consume records from one or more Kafka topics.

Consumers belonging to the same group share the processing workload.

The consumer group is identified by a unique `group.id`.

```properties
spring.kafka.consumer.group-id=lab03-notification-group
```

Kafka uses this identifier to manage group membership, partition assignments, and committed offsets.

### 3.2 Partition Assignment

Within the same consumer group, a partition can be assigned to only one consumer at a time.

However, a single consumer can consume records from multiple partitions.

For a topic containing three partitions:

| Partitions | Consumers | Assignment |
|---|---|---|
| 3 | 1 | One consumer handles all partitions |
| 3 | 2 | One consumer handles two partitions, another handles one |
| 3 | 3 | Each consumer handles one partition |
| 3 | 4 | Three consumers receive assignments, one remains idle |
| 3 | 5 | Three consumers receive assignments, two remain idle |

These examples assume that all consumers subscribe to the same single topic.

The maximum useful consumer parallelism within a group is limited by the number of available partitions.

### 3.3 Concurrency

Concurrency allows a Spring Kafka listener container to create multiple consumer instances within the same application.

```java
@KafkaListener(
    topics = "lab03-order-events",
    concurrency = "3"
)
```

This configuration creates three consumer instances, each running with its own consumer thread.

Important distinctions:

- Concurrency determines the number of consumers created by the listener container.
- Partition count determines the available consumption parallelism.
- Consumer groups determine how consumers cooperate.
- Kafka manages partition assignment automatically.

Consumers are created when the listener container starts, not when new records arrive.

Even when a topic is empty, consumers can remain active and wait for incoming records.

### 3.4 Parallel Consumption

Partitions allow multiple consumers to process records concurrently.

Records within an individual partition are consumed in offset order, while records from different partitions can be processed independently.

Kafka does not guarantee global ordering across multiple partitions.

Using the same record key with the default key-based partitioning behavior allows related events to be routed to the same partition, provided that the partition count remains unchanged.

### 3.5 Multiple Consumer Groups

Different consumer groups can independently consume the same records from a topic.

Unlike consumers within the same group, different groups do not share partition assignments with each other.

For example:

| Microservice | Consumer Group |
|---|---|
| Notification Service | notification-group |
| Stock Service | stock-group |

Both services can consume the same order events while performing different business operations.

Kafka does not need to duplicate records into separate topics for each consumer group.

### 3.6 Consumer Group Offsets

An offset identifies the position of a record within a partition.

Kafka tracks committed offsets independently for each consumer group, topic, and partition.

Consider a partition containing five records:

```text
Partition 0

Offset:    0     1     2     3     4
Record:   E1    E2    E3    E4    E5
```

Two consumer groups may have different committed offsets:

| Consumer Group | Committed Offset | Next Record |
|---|---:|---|
| notification-group | 3 | E4 |
| stock-group | 1 | E2 |

The committed offset represents the next position from which consumption should resume.

One group's progress does not affect another group's progress.

Consuming a record does not immediately remove it from Kafka. Record availability is governed by the topic's retention and cleanup configuration.

### 3.7 Consumer Rebalancing

Rebalancing is the process of redistributing partition assignments among consumers within a consumer group.

Rebalancing may occur when:

- A consumer joins the group.
- A consumer leaves the group.
- A consumer fails or becomes unavailable.
- The number of subscribed topic partitions changes.
- Consumer subscriptions change.

Example before rebalancing:

```text
Consumer Group
│
├── Consumer 1 → Partition 0, Partition 1
└── Consumer 2 → Partition 2
```

After a third consumer joins:

```text
Consumer Group
│
├── Consumer 1 → Partition 0
├── Consumer 2 → Partition 1
└── Consumer 3 → Partition 2
```

The exact assignment depends on the configured partition assignment strategy.

Rebalancing enables consumer groups to adapt to membership changes and failures.

## 4. Architecture

The implemented architecture consists of two independent Spring Boot microservices communicating asynchronously through Kafka.

```text
                    HTTP POST
                        │
                        ▼
                ┌───────────────┐
                │ Order Service │
                │   Producer    │
                └───────┬───────┘
                        │
                        ▼
          Topic: lab03-order-events
       ┌──────────┬──────────┬──────────┐
       │Partition0│Partition1│Partition2│
       └────┬─────┴────┬─────┴────┬─────┘
            │          │          │
            ▼          ▼          ▼
       Consumer 1  Consumer 2  Consumer 3
       ┌────────────────────────────────┐
       │      Notification Service      │
       │                                │
       │   lab03-notification-group     │
       │        Concurrency: 3          │
       └────────────────────────────────┘
```

The Order Service does not need to know how many consumers are running.

Kafka manages the distribution of records through partitions and consumer groups.

## 5. Technologies

| Technology | Purpose |
|---|---|
| Java 21 | Application development |
| Spring Boot | Microservice framework |
| Spring Kafka | Kafka integration |
| Apache Kafka | Event streaming platform |
| Maven | Dependency and module management |
| Docker Compose | Infrastructure management |
| Kafka UI | Topic and consumer group inspection |
| Postman | HTTP endpoint testing |

## 6. Project Structure

```text
lab-03-consumer-groups-concurrency/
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
│       │   └── producer/
│       │       └── OrderProducer.java
│       └── resources/
│           └── application.properties
├── notification-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/kafkalab/notification/
│       │   ├── NotificationServiceApplication.java
│       │   └── consumer/
│       │       └── OrderConsumer.java
│       └── resources/
│           └── application.properties
└── README.md
```

## 7. Implementation

### 7.1 Topic Configuration

The Order Service defines a Kafka topic containing three partitions.

```java
package com.kafkalab.order.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder
                .name("lab03-order-events")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

Configuration details:

| Setting | Value | Purpose |
|---|---|---|
| Topic | lab03-order-events | Stores order events |
| Partitions | 3 | Enables parallel consumption |
| Replication factor | 1 | Supports the local single-broker environment |

Spring Boot uses KafkaAdmin to process the `NewTopic` bean and create or update the topic when appropriate.

### 7.2 Order Producer

The producer publishes order events using a key-value structure.

```java
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void sendOrder(String orderId, String status) {
        kafkaTemplate.send(
                "lab03-order-events",
                orderId,
                status
        );
    }
}
```

The record consists of:

- Topic: `lab03-order-events`
- Key: Order ID
- Value: Order status

The order ID is used as the key to preserve partition-level ordering for related order events under a stable partitioning configuration.

The producer is independent of consumer group membership and concurrency settings.

### 7.3 Order Service

The service layer delegates event publishing to the producer.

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

This separation keeps the service layer independent of low-level Kafka publishing details.

### 7.4 Order Controller

The controller exposes an HTTP endpoint for publishing order events.

```java
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(
            @RequestParam String orderId,
            @RequestParam String status
    ) {
        orderService.createOrder(orderId, status);
    }
}
```

The controller receives the order ID and status from HTTP request parameters and passes them to the service layer.

This endpoint is intentionally simplified to focus on Kafka behavior rather than order persistence or business validation.

### 7.5 Concurrent Kafka Consumer

The Notification Service uses a concurrent Kafka listener.

```java
package com.kafkalab.notification.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {

    @KafkaListener(
            topics = "lab03-order-events",
            concurrency = "3"
    )
    public void receiveOrder(
            ConsumerRecord<String, String> record
    ) {
        System.out.println(
                "Thread: " + Thread.currentThread().getName()
        );

        System.out.println("Key: " + record.key());
        System.out.println("Value: " + record.value());
        System.out.println("Partition: " + record.partition());
        System.out.println("Offset: " + record.offset());
    }
}
```

Spring Kafka automatically invokes the listener method when records are consumed.

The `ConsumerRecord` object is provided by Kafka and contains both the record data and its metadata.

| Method | Description |
|---|---|
| `record.key()` | Order ID |
| `record.value()` | Order status |
| `record.partition()` | Partition containing the record |
| `record.offset()` | Record position within the partition |
| `Thread.currentThread().getName()` | Thread processing the record |

Printing the thread name makes it possible to observe concurrent consumption.

Because multiple threads can execute the listener simultaneously, separate console output lines may interleave.

## 8. Application Configuration

### Order Service

```properties
spring.application.name=lab03-order-service
server.port=8081

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer
```

### Notification Service

```properties
spring.application.name=lab03-notification-service
server.port=8082

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.consumer.group-id=lab03-notification-group
spring.kafka.consumer.auto-offset-reset=earliest

spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.StringDeserializer
```

The `earliest` offset reset policy instructs the consumer to start from the earliest available offset when no valid committed offset exists.

It does not force the consumer to reread all records every time the application restarts.

Concurrency can also be configured through application properties:

```properties
spring.kafka.listener.concurrency=3
```

In this lab, concurrency is configured directly through the `@KafkaListener` annotation.

## 9. Running the Lab

### Step 1 — Start Kafka Infrastructure

From the root directory:

```bash
docker compose up -d
```

Available infrastructure:

| Component | Address |
|---|---|
| Kafka Broker | localhost:9092 |
| Kafka UI | http://localhost:8080 |

### Step 2 — Start Microservices

Run the following Spring Boot applications:

- OrderServiceApplication
- NotificationServiceApplication

Ensure that applications from previous labs are stopped to avoid port conflicts.

### Step 3 — Publish Order Events

Send HTTP POST requests using Postman.

```http
POST http://localhost:8081/orders?orderId=20&status=CREATED
```

Additional requests:

```http
POST http://localhost:8081/orders?orderId=30&status=CREATED

POST http://localhost:8081/orders?orderId=40&status=CREATED

POST http://localhost:8081/orders?orderId=20&status=PAID

POST http://localhost:8081/orders?orderId=20&status=PREPARING

POST http://localhost:8081/orders?orderId=20&status=DELIVERED
```

## 10. Practical Experiments

### Experiment 1 — Concurrent Consumption

Configuration:

```text
Partitions: 3
Concurrency: 3
Consumer Group: lab03-notification-group
```

Observed consumer output:

```text
Thread: KafkaListenerEndpointContainer#0-1-C-1
Key: 20
Value: CREATED
Partition: 1
Offset: 0

Thread: KafkaListenerEndpointContainer#0-0-C-1
Key: 30
Value: CREATED
Partition: 0
Offset: 5

Thread: KafkaListenerEndpointContainer#0-2-C-1
Key: 40
Value: CREATED
Partition: 2
Offset: 2
```

The thread names above are shortened for readability.

Observed partition distribution:

| Consumer Thread | Partition |
|---|---|
| #0-0-C-1 | Partition 0 |
| #0-1-C-1 | Partition 1 |
| #0-2-C-1 | Partition 2 |

The results demonstrate that three different consumer threads processed records from three different partitions.

Thread names and partition assignments are not guaranteed to remain identical after a rebalance.

### Experiment 2 — Ordering with the Same Key

Multiple events were published using order ID `20`.

Observed results:

| Key | Value | Partition | Offset |
|---|---|---:|---:|
| 20 | CREATED | 1 | 0 |
| 20 | PAID | 1 | 1 |
| 20 | PREPARING | 1 | 2 |
| 20 | DELIVERED | 1 | 3 |

All four events were consumed from the same partition in increasing offset order.

This demonstrates how key-based partitioning supports ordered processing of related business events.

### Experiment 3 — Kafka UI Inspection

Kafka UI was used to inspect the topic configuration and identify the partition count.

Kafka UI provides visibility into:

- Topics
- Partition counts
- Stored records
- Consumer groups
- Consumer membership
- Consumer lag

Consumer group membership and partition assignments can be inspected by navigating to:

```text
Consumers → lab03-notification-group
```

The console output was used to verify which consumer threads processed the records.

## 11. Additional Conceptual Scenarios

The following scenarios extend the concepts demonstrated in the implemented lab. They are theoretical examples rather than additional implemented or verified experiments.

### Scenario 1 — Single Consumer

```java
@KafkaListener(
    topics = "lab03-order-events",
    concurrency = "1"
)
```

Expected assignment:

```text
Consumer 1
├── Partition 0
├── Partition 1
└── Partition 2
```

One consumer handles all three partitions.

### Scenario 2 — Two Consumers

```java
@KafkaListener(
    topics = "lab03-order-events",
    concurrency = "2"
)
```

Possible assignment:

```text
Consumer 1 → Partition 0, Partition 1
Consumer 2 → Partition 2
```

The workload is distributed between two consumers.

### Scenario 3 — Excess Consumers

```java
@KafkaListener(
    topics = "lab03-order-events",
    concurrency = "4"
)
```

Possible assignment:

```text
Consumer 1 → Partition 0
Consumer 2 → Partition 1
Consumer 3 → Partition 2
Consumer 4 → Idle
```

Adding more consumers than available partitions does not increase partition-level parallelism within the same group.

### Scenario 4 — Independent Consumer Groups

Consider an additional Stock Service that needs to consume the same order events.

```text
                 Order Service
                       │
                       ▼
              lab03-order-events
                       │
           ┌───────────┴───────────┐
           ▼                       ▼
   Notification Service       Stock Service
   notification-group         stock-group
```

Notification Service:

```java
@KafkaListener(
    topics = "lab03-order-events",
    groupId = "lab03-notification-group"
)
```

Stock Service:

```java
@KafkaListener(
    topics = "lab03-order-events",
    groupId = "lab03-stock-group"
)
```

Both consumer groups can independently consume the same records.

The Notification Service could send customer notifications, while the Stock Service could perform inventory-related operations.

Each group maintains its own partition assignments and committed offsets.

The Stock Service is presented as an architectural example and is not implemented in this lab.

### Scenario 5 — Incorrect Consumer Group Design

Suppose Notification Service and Stock Service use the same consumer group.

```text
Consumer Group: order-processing-group

Notification Service → Partition 0
Stock Service        → Partition 1, Partition 2
```

In this configuration, the services share the workload rather than independently consuming every record.

Some events may reach only the Notification Service, while others may reach only the Stock Service.

This would be inappropriate if both services must process every order event.

Independent business operations that require the same event stream should generally use different consumer groups.

## 12. Producer and Consumer Roles in Microservices

Producer and consumer are responsibilities, not fixed microservice identities.

A microservice can act as both a producer and a consumer.

Consider the following workflow:

```text
Order Service
      │
      ▼
order-created
      │
      ▼
Stock Service
      │
      ▼
stock-failed
      │
      ▼
Order Service
```

The Order Service publishes an order creation event.

The Stock Service consumes the event, checks inventory, and publishes a failure event if insufficient stock is available.

The Order Service consumes the failure event and performs the appropriate business operation.

| Microservice | Produces | Consumes |
|---|---|---|
| Order Service | order-created | stock-failed |
| Stock Service | stock-failed | order-created |

A service does not need to consume its own published events unless there is a specific business requirement.

This workflow is conceptual and will be explored in more advanced event-driven architecture labs.

## 13. Scalability and Performance

Kafka supports horizontal scaling through partitions and consumer groups.

Consider six records distributed evenly across three partitions.

Assume that each record requires three seconds to process.

| Consumers | Ideal Processing Time |
|---|---:|
| 1 | 18 seconds |
| 2 | 12 seconds |
| 3 | 6 seconds |
| 4 | 6 seconds |

These values represent a simplified theoretical model, not measured benchmark results.

Actual performance depends on:

- Partition distribution
- Record processing time
- Consumer configuration
- Network latency
- External dependencies
- Available system resources

Increasing consumer concurrency alone does not guarantee higher throughput.

Partition count and workload distribution must also be considered.

## 14. Troubleshooting

### Topic Created with an Unexpected Partition Count

During the lab, the topic initially contained only one partition instead of three.

The `KafkaConfig` class was missing its expected package declaration:

```java
package com.kafkalab.order.config;
```

Without the correct package declaration, the configuration class was outside the application's normal component scanning hierarchy.

Consequently, the intended `NewTopic` configuration was not applied. Automatic topic creation was the likely explanation for the initial single-partition topic.

After correcting the package declaration and restarting the Order Service, records were successfully consumed from three partitions.

### Important Consideration When Increasing Partitions

Increasing a topic's partition count does not redistribute existing records.

Existing records remain in their original partitions.

However, future records with the same key may be routed to a different partition because the partitioning calculation depends on the available partition count.

Therefore, increasing partitions in a production system requires careful consideration when key-based ordering is important.

## 15. Comparison with Previous Labs

| Feature | Lab 01 | Lab 02 | Lab 03 |
|---|---|---|---|
| Basic producer | Yes | Yes | Yes |
| Basic consumer | Yes | Yes | Yes |
| Key-value records | No | Yes | Yes |
| Multiple partitions | No | Yes | Yes |
| Partition metadata | No | Yes | Yes |
| Key-based ordering | No | Yes | Yes |
| Concurrent consumption | No | No | Yes |
| Consumer thread inspection | No | No | Yes |
| Multiple consumer group concepts | No | No | Yes |
| Rebalancing concepts | No | No | Yes |

## 16. Scope and Limitations

This lab intentionally focuses on Kafka consumption and scalability fundamentals.

The following features are outside the implemented scope:

- Database persistence
- Real notification delivery
- Inventory management
- JSON event serialization
- Manual offset acknowledgment
- Retry mechanisms
- Dead Letter Topics
- Idempotent consumption
- Producer delivery confirmation
- Kafka transactions
- Production-grade performance benchmarking

The HTTP endpoint demonstrates event publishing but does not confirm successful Kafka delivery or downstream processing.

These topics will be introduced in subsequent labs.

## 17. Key Takeaways

- Consumer groups enable distributed and cooperative consumption.
- Consumers within the same group share partition assignments.
- A partition is assigned to at most one consumer within a group at a time.
- A consumer can handle multiple partitions.
- Concurrency creates multiple consumers within a single application.
- Consumers are created independently of incoming records.
- Consumer parallelism is limited by available partitions.
- Different consumer groups can independently consume the same records.
- Committed offsets are tracked separately for each group and partition.
- Rebalancing redistributes partition assignments when group membership or relevant topic metadata changes.
- A microservice can act as both a producer and a consumer.
- Kafka producers and consumers remain loosely coupled.

## 18. Next Lab

### Lab 04 — JSON Serialization & Deserialization

The next lab introduces structured event communication using Java objects instead of plain String values.

Topics include:

- Java records as event models
- JSON serialization
- JSON deserialization
- Kafka producer and consumer type configuration
- Deserialization error handling
- Poison pill records
- Kafka headers
- Correlation IDs

The objective is to move from simple key-value String records toward structured event-driven communication between microservices.