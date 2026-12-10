# Lab 04 — JSON Serialization & Deserialization

## 1. Objective

The objective of this lab is to understand how structured Java objects can be exchanged between independent microservices using Apache Kafka.

Previous labs focused on sending and consuming String-based records. This lab introduces structured JSON events and explains how serialization and deserialization enable communication between distributed applications.

### Learning Objectives

- Sending Java objects through Kafka
- Creating immutable event models using Java records
- Understanding serialization and deserialization
- Configuring JSON serializers and deserializers
- Understanding event contracts between microservices
- Inspecting JSON records using Kafka UI
- Understanding deserialization failures and poison pill records
- Understanding Kafka headers and correlation IDs

## 2. Business Scenario

In previous labs, the Order Service published order events containing only an order ID and a status.

However, real-world microservices often require more detailed information to perform their business operations.

For example, a Notification Service may need the following information:

- Order ID
- Customer ID
- Product name
- Order price
- Order status

Instead of sending individual String values, the Order Service publishes a structured event containing all relevant information.

### Previous Approach

```java
kafkaTemplate.send("lab03-order-events", orderId, status);
```

Kafka record:

```text
Key: 101
Value: CREATED
```

### Current Approach

```java
kafkaTemplate.send("lab04-order-events", event.orderId(), event);
```

Kafka record:

```text
Key: 101
```

Value:

```json
{
  "orderId": "101",
  "customerId": 5,
  "product": "Laptop",
  "price": 25000,
  "status": "CREATED"
}
```

Structured events allow multiple related fields to be transferred together through a single Kafka record.

## 3. Core Concepts

### 3.1 Serialization

Serialization is the process of converting an object into a format suitable for storage or transmission.

Kafka stores record keys and values as byte arrays rather than Java objects.

Therefore, Java objects must be serialized before being sent to Kafka.

```text
Java Object
     │
     ▼
JsonSerializer
     │
     ▼
JSON Bytes
     │
     ▼
Kafka Broker
```

Spring Kafka provides `JsonSerializer` to convert Java objects into JSON bytes.

### 3.2 Deserialization

Deserialization is the reverse process of serialization.

It converts received bytes into a usable application-level object.

```text
Kafka Broker
     │
     ▼
JSON Bytes
     │
     ▼
JsonDeserializer
     │
     ▼
Java Object
```

Spring Kafka provides `JsonDeserializer` to reconstruct Java objects from JSON data.

### 3.3 Serialization in Previous Labs

Serialization was already present in previous labs.

The difference is the type of data being serialized.

| Component | Previous Labs | Lab 04 |
|---|---|---|
| Key type | String | String |
| Value type | String | OrderEvent |
| Key serializer | StringSerializer | StringSerializer |
| Value serializer | StringSerializer | JsonSerializer |
| Key deserializer | StringDeserializer | StringDeserializer |
| Value deserializer | StringDeserializer | JsonDeserializer |

Serialization is required regardless of whether the application sends a simple String or a complex Java object.

### 3.4 Java Records

Java records provide a concise way to define data-oriented classes.

They automatically provide:

- Canonical constructor
- Component accessor methods
- equals()
- hashCode()
- toString()
- Final component fields

Example:

```java
public record OrderEvent(
        String orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {
}
```

Records are useful for event models because events generally represent information about something that has already happened.

Their component references cannot be reassigned after construction. However, records are not necessarily deeply immutable if they contain mutable objects.

The component types used in this lab are immutable.

### 3.5 Event Contracts

An event contract defines the structure and meaning of data exchanged between applications.

For example:

| Field | Type | Description |
|---|---|---|
| orderId | String | Order identifier |
| customerId | Long | Customer identifier |
| product | String | Product name |
| price | BigDecimal | Order price |
| status | String | Order status |

The producer and consumer must agree on a compatible event structure.

They do not necessarily need to share the same Java class or package.

In this lab, each microservice defines its own compatible `OrderEvent` record.

This allows the services to remain independently deployable.

## 4. Architecture

The lab consists of two Spring Boot microservices communicating asynchronously through Kafka.

```text
                   Postman
                      │
                HTTP POST /orders
                      │
                      ▼
              ┌───────────────┐
              │OrderController│
              └───────┬───────┘
                      │
                      ▼
               ┌────────────┐
               │OrderService│
               └──────┬─────┘
                      │
                      ▼
              ┌─────────────┐
              │OrderProducer│
              └──────┬──────┘
                     │
              JsonSerializer
                     │
                     ▼
        Topic: lab04-order-events
        ┌────────┬────────┬────────┐
        │   P0   │   P1   │   P2   │
        └────────┴────────┴────────┘
                     │
              JsonDeserializer
                     │
                     ▼
              ┌─────────────┐
              │OrderConsumer│
              └──────┬──────┘
                     │
                     ▼
            Notification Service
```

### Service Responsibilities

| Microservice | Responsibility |
|---|---|
| Order Service | Receives HTTP requests and publishes structured order events |
| Notification Service | Consumes and deserializes order events |
| Kafka Broker | Stores serialized records |
| Kafka UI | Provides visibility into topics and stored records |

The Notification Service does not expose an HTTP endpoint for consuming Kafka records.

Its entry point is the `@KafkaListener` method.

## 5. Technologies

| Technology | Purpose |
|---|---|
| Java 21 | Application development |
| Spring Boot | Microservice framework |
| Spring Kafka | Kafka integration |
| Apache Kafka | Event streaming platform |
| Jackson | JSON serialization and deserialization |
| Maven | Dependency and module management |
| Docker Compose | Infrastructure management |
| Kafka UI | Topic and record inspection |
| Postman | HTTP endpoint testing |

## 6. Project Structure

```text
lab-04-json-serialization/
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
│       │       └── OrderEvent.java
│       └── resources/
│           └── application.properties
├── notification-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/kafkalab/notification/
│       │   ├── NotificationServiceApplication.java
│       │   ├── consumer/
│       │   │   └── OrderConsumer.java
│       │   └── event/
│       │       └── OrderEvent.java
│       └── resources/
│           └── application.properties
└── README.md
```

## 7. Producer Implementation

### 7.1 OrderEvent

The Order Service defines the event model that will be published to Kafka.

```java
package com.kafkalab.order.event;

import java.math.BigDecimal;

public record OrderEvent(
        String orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {
}
```

`BigDecimal` is used for monetary values to avoid binary floating-point precision problems.

### 7.2 Topic Configuration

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
                .name("lab04-order-events")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

| Configuration | Value |
|---|---|
| Topic | lab04-order-events |
| Partitions | 3 |
| Replication factor | 1 |

The replication factor is intentionally set to one because the lab uses a local single-broker Kafka environment.

JSON serialization does not require a different partitioning configuration.

### 7.3 OrderProducer

```java
package com.kafkalab.order.producer;

import com.kafkalab.order.event.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public void sendOrder(OrderEvent event) {
        kafkaTemplate.send(
                "lab04-order-events",
                event.orderId(),
                event
        );
    }
}
```

The `KafkaTemplate` generic parameters define the key and value types.

```java
KafkaTemplate<String, OrderEvent>
```

- Key type: String
- Value type: OrderEvent

The `send()` method receives three arguments:

```java
send(topic, key, value)
```

| Argument | Value |
|---|---|
| Topic | lab04-order-events |
| Key | event.orderId() |
| Value | event |

The order ID remains the Kafka record key.

The entire `OrderEvent` object becomes the record value.

The producer does not manually convert the object into JSON. The configured `JsonSerializer` performs this operation automatically.

### 7.4 OrderService

```java
package com.kafkalab.order.service;

import com.kafkalab.order.event.OrderEvent;
import com.kafkalab.order.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderProducer orderProducer;

    public void createOrder(OrderEvent event) {
        orderProducer.sendOrder(event);
    }
}
```

The service layer receives the event from the controller and delegates Kafka publishing to the producer.

This lab intentionally excludes database persistence and complex business logic.

### 7.5 OrderController

```java
package com.kafkalab.order.controller;

import com.kafkalab.order.event.OrderEvent;
import com.kafkalab.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(@RequestBody OrderEvent event) {
        orderService.createOrder(event);
    }
}
```

Previous labs used `@RequestParam` to receive individual values.

This lab uses `@RequestBody` to receive structured JSON data.

Spring MVC automatically converts the HTTP request body into an `OrderEvent` object.

### 7.6 Producer Configuration

```properties
spring.application.name=lab04-order-service
server.port=8081

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer

spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer
```

The key serializer remains unchanged because the order ID is still a String.

The value serializer is changed to `JsonSerializer` because the value is now a Java object.

## 8. Consumer Implementation

### 8.1 Consumer Event Model

The Notification Service defines its own event model.

```java
package com.kafkalab.notification.event;

import java.math.BigDecimal;

public record OrderEvent(
        String orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {
}
```

Although both services define a record named `OrderEvent`, they belong to different Java packages.

```text
Producer:
com.kafkalab.order.event.OrderEvent

Consumer:
com.kafkalab.notification.event.OrderEvent
```

The consumer reconstructs its own local object from the received JSON data.

It does not receive the original Java object instance created by the producer.

### 8.2 Consumer Configuration

```properties
spring.application.name=lab04-notification-service
server.port=8082

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.consumer.group-id=lab04-notification-group
spring.kafka.consumer.auto-offset-reset=earliest

spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer

spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer

spring.kafka.consumer.properties.spring.json.trusted.packages=com.kafkalab.notification.event

spring.kafka.consumer.properties.spring.json.value.default.type=com.kafkalab.notification.event.OrderEvent

spring.kafka.consumer.properties.spring.json.use.type.headers=false
```

### 8.3 JSON Deserializer Configuration Details

#### trusted.packages

```properties
spring.kafka.consumer.properties.spring.json.trusted.packages=com.kafkalab.notification.event
```

Defines packages trusted by the JSON type resolution mechanism.

Restricting trusted packages is preferable to allowing arbitrary packages through wildcard configuration.

#### value.default.type

```properties
spring.kafka.consumer.properties.spring.json.value.default.type=com.kafkalab.notification.event.OrderEvent
```

Defines the target Java type used when deserializing the record value without relying on producer type headers.

#### use.type.headers

```properties
spring.kafka.consumer.properties.spring.json.use.type.headers=false
```

Instructs the deserializer to ignore producer-provided Java type information.

By default, Spring Kafka's JSON serializer can include Java type information in Kafka record headers.

The producer and consumer use different Java packages in this lab. Therefore, the consumer is configured to deserialize JSON into its own local event model.

This avoids requiring the producer's Java class on the consumer's classpath.

### 8.4 OrderConsumer

```java
package com.kafkalab.notification.consumer;

import com.kafkalab.notification.event.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {

    @KafkaListener(topics = "lab04-order-events")
    public void receiveOrder(OrderEvent event) {

        System.out.println("Order ID: " + event.orderId());
        System.out.println("Customer ID: " + event.customerId());
        System.out.println("Product: " + event.product());
        System.out.println("Price: " + event.price());
        System.out.println("Status: " + event.status());
    }
}
```

Spring Kafka automatically invokes the listener method after successfully deserializing the Kafka record.

The `OrderEvent` parameter is supplied by Spring Kafka.

The application does not manually call `receiveOrder()`.

Unlike Lab 03, this lab uses the default single-consumer concurrency because its primary focus is serialization rather than parallel consumption.

## 9. End-to-End Data Flow

The complete communication process involves multiple conversions.

```text
HTTP JSON Request
        │
        ▼
Spring MVC / Jackson
        │
        ▼
Producer-side OrderEvent
        │
        ▼
OrderController
        │
        ▼
OrderService
        │
        ▼
OrderProducer
        │
        ▼
JsonSerializer
        │
        ▼
Kafka Record Value (JSON Bytes)
        │
        ▼
JsonDeserializer
        │
        ▼
Consumer-side OrderEvent
        │
        ▼
@KafkaListener
```

| Stage | Input | Output |
|---|---|---|
| HTTP request conversion | JSON | Java object |
| Kafka serialization | Java object | JSON bytes |
| Kafka storage | Bytes | Stored record |
| Kafka deserialization | JSON bytes | Java object |
| Listener execution | Java object | Application processing |

HTTP request deserialization and Kafka deserialization are separate operations.

## 10. Running the Lab

### Step 1 — Start Kafka Infrastructure

From the root project directory:

```bash
docker compose up -d
```

| Component | Address |
|---|---|
| Kafka Broker | localhost:9092 |
| Kafka UI | http://localhost:8080 |

### Step 2 — Start Microservices

Run:

- OrderServiceApplication
- NotificationServiceApplication

Ensure that applications from previous labs are stopped to avoid port conflicts.

### Step 3 — Send an HTTP Request

Method:

```http
POST http://localhost:8081/orders
```

Content-Type:

```text
application/json
```

Request body:

```json
{
  "orderId": "101",
  "customerId": 5,
  "product": "Laptop",
  "price": 25000,
  "status": "CREATED"
}
```

## 11. Practical Experiments

### Experiment 1 — JSON Event Publishing

The Order Service received the HTTP request and published a structured JSON event.

The HTTP endpoint returned:

```text
200 OK
```

The record was subsequently observed in Kafka UI.

Observed Kafka metadata:

| Property | Value |
|---|---|
| Topic | lab04-order-events |
| Key | 101 |
| Partition | 2 |
| Offset | 0 |
| Value format | JSON |

This confirms that the record was successfully serialized and stored in Kafka.

### Experiment 2 — JSON Event Consumption

The Notification Service successfully received the event.

Expected console output for the submitted request:

```text
Order ID: 101
Customer ID: 5
Product: Laptop
Price: 25000
Status: CREATED
```

The successful consumption confirms that the JSON value was compatible with the consumer's local event model.

### Experiment 3 — Kafka UI Inspection

Navigate to:

```text
Kafka UI
└── Topics
    └── lab04-order-events
        └── Messages
```

Kafka UI can be used to inspect:

- Record key
- JSON value
- Partition
- Offset
- Timestamp
- Headers

The stored JSON representation can be inspected independently of the producer and consumer applications.

### HTTP Success vs Kafka Success

An HTTP `200 OK` response does not independently guarantee successful Kafka publishing or downstream consumption.

The producer uses the asynchronous `KafkaTemplate.send()` method without explicitly checking its result.

The following operations have separate success conditions:

```text
HTTP Request Accepted
         │
         ▼
Kafka Record Published
         │
         ▼
Record Deserialized
         │
         ▼
Consumer Processing Completed
```

Producer delivery confirmation will be explored in a subsequent lab.

## 12. Poison Pill Records

This section introduces a theoretical scenario that was not implemented as an additional practical experiment.

### 12.1 What Is a Poison Pill?

A poison pill is a problematic record that a consumer cannot deserialize or process successfully.

Consider the following valid event:

```json
{
  "orderId": "101",
  "customerId": 5,
  "product": "Laptop",
  "price": 25000,
  "status": "CREATED"
}
```

Now consider an incompatible event:

```json
{
  "orderId": "102",
  "customerId": "abc",
  "product": "Laptop",
  "price": "invalid",
  "status": "CREATED"
}
```

The consumer expects:

```java
Long customerId;
BigDecimal price;
```

The incompatible values may cause a deserialization exception.

### 12.2 Common Causes

Poison pill records may result from:

- Malformed JSON
- Incompatible field types
- Unexpected event formats
- Incompatible event contract changes
- Incorrect serializer configuration
- Records produced by another application using a different format

Kafka does not automatically validate records against the consumer's Java event model.

### 12.3 Why Poison Pills Are Dangerous

Consider the following partition:

```text
Partition 0

Offset 0 → Valid record
Offset 1 → Valid record
Offset 2 → Invalid record
Offset 3 → Valid record
Offset 4 → Valid record
```

Without appropriate error handling, the consumer may repeatedly fail at offset 2 and prevent subsequent records from being processed.

```text
Offset:    0       1       2       3       4
Status:   OK      OK     ERROR   WAIT    WAIT
                          ▲
                          │
                       Consumer
```

A single problematic record can interrupt normal consumption.

## 13. ErrorHandlingDeserializer

### 13.1 The Problem

Deserialization occurs before the listener method is invoked.

```text
Kafka Record
      │
      ▼
JsonDeserializer
      │
      X  Deserialization failure
      │
      ▼
@KafkaListener
```

Because the failure occurs before the listener receives an event, a try-catch block inside the listener cannot directly handle the original deserialization failure.

### 13.2 The Solution

Spring Kafka provides `ErrorHandlingDeserializer`, which wraps another deserializer.

```text
Kafka Record
      │
      ▼
ErrorHandlingDeserializer
      │
      ▼
JsonDeserializer
      │
      ├── Success → Listener
      │
      └── Failure → Error information
                         │
                         ▼
                  Error Handler
```

When the delegate deserializer fails, `ErrorHandlingDeserializer` captures the exception and makes failure information available through record headers.

For a standard record listener, the container can route the failed record to its error handling mechanism instead of invoking the listener normally.

### 13.3 Example Configuration

The following configuration demonstrates how the existing consumer could be extended:

```properties
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.ErrorHandlingDeserializer

spring.kafka.consumer.properties.spring.deserializer.value.delegate.class=org.springframework.kafka.support.serializer.JsonDeserializer
```

The existing JSON target type and type header configuration would remain applicable.

### 13.4 Responsibilities

| Component | Responsibility |
|---|---|
| JsonDeserializer | Converts JSON bytes into Java objects |
| ErrorHandlingDeserializer | Captures deserialization failures |
| Error Handler | Determines how failed records are handled |
| Retry Mechanism | Retries appropriate failures |
| Dead Letter Topic | Stores records that cannot be processed successfully |

`ErrorHandlingDeserializer` does not repair invalid JSON or automatically publish failed records to a Dead Letter Topic.

Recovery behavior depends on the configured error handler and recoverer.

Retry and DLT mechanisms will be implemented in subsequent labs.

## 14. Kafka Headers

### 14.1 What Are Kafka Headers?

Kafka headers allow additional metadata to be attached to a record independently of its key and value.

A Kafka record can contain:

```text
Kafka Record
├── Key
├── Value
├── Headers
├── Partition
├── Offset
└── Timestamp
```

Example:

```text
Key:
101

Value:
{
  "orderId": "101",
  "status": "CREATED"
}

Headers:
event-type: ORDER_CREATED
event-version: 1
correlation-id: req-789
source-service: order-service
```

Headers are useful for transporting technical metadata without modifying the business event payload.

### 14.2 Common Use Cases

| Header | Purpose |
|---|---|
| event-type | Identifies the event category |
| event-version | Identifies the event contract version |
| correlation-id | Associates related operations |
| source-service | Identifies the producing service |
| traceparent | Carries distributed tracing context |

These are example application-level conventions rather than mandatory Kafka headers.

Kafka header values are represented as byte arrays.

### 14.3 Adding Headers to a ProducerRecord

The following example demonstrates how custom headers could be added.

```java
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

public void sendOrder(OrderEvent event) {

    ProducerRecord<String, OrderEvent> record =
            new ProducerRecord<>(
                    "lab04-order-events",
                    event.orderId(),
                    event
            );

    record.headers().add(
            "event-type",
            "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)
    );

    kafkaTemplate.send(record);
}
```

`ProducerRecord` allows the producer to configure additional record metadata before publishing.

### 14.4 Reading Headers

A consumer can access custom headers using the `@Header` annotation.

```java
import org.springframework.messaging.handler.annotation.Header;

@KafkaListener(topics = "lab04-order-events")
public void receiveOrder(
        OrderEvent event,
        @Header(
                name = "event-type",
                required = false
        ) byte[] eventType
) {

    if (eventType != null) {
        System.out.println(
                new String(eventType, StandardCharsets.UTF_8)
        );
    }

    System.out.println(event);
}
```

Alternatively, the consumer can access headers through `ConsumerRecord.headers()`.

### 14.5 Headers vs Event Payload

| Event Payload | Kafka Headers |
|---|---|
| Contains business information | Contains additional metadata |
| Order ID | Correlation ID |
| Customer ID | Event version |
| Product | Source service |
| Price | Tracing context |
| Order status | Event type |

The exact placement of information depends on the application's event contract and architectural requirements.

Custom header examples in this section are conceptual and were not added to the implemented lab.

## 15. Correlation ID

### 15.1 What Is a Correlation ID?

A correlation ID is an identifier used to associate multiple related operations across a distributed system.

Consider an order creation workflow involving several microservices.

```text
Client Request
Correlation ID: req-789
        │
        ▼
Order Service
Correlation ID: req-789
        │
        ▼
Kafka: order-created
Correlation ID: req-789
        │
        ├───────────────────┐
        ▼                   ▼
Notification Service    Stock Service
req-789                 req-789
                            │
                            ▼
                     Kafka: stock-updated
                     Correlation ID: req-789
```

Although these operations execute in different applications, they belong to the same logical business workflow.

The correlation ID makes it easier to associate their logs and events.

### 15.2 Why Is It Important?

Microservices execute independently and may communicate asynchronously.

Without a shared identifier, investigating failures across multiple services can become difficult.

Example logs:

```text
[Order Service]
correlationId=req-789 Order created

[Notification Service]
correlationId=req-789 Event received

[Stock Service]
correlationId=req-789 Inventory updated
```

A developer can search for `req-789` to identify related operations.

### 15.3 Generating a Correlation ID

A correlation ID can be generated at the entry point of a workflow.

```java
String correlationId = UUID.randomUUID().toString();
```

If an appropriate correlation ID already exists, it can be propagated rather than generating a new identifier at every service.

### 15.4 Propagating a Correlation ID

```java
ProducerRecord<String, OrderEvent> record =
        new ProducerRecord<>(
                "lab04-order-events",
                event.orderId(),
                event
        );

record.headers().add(
        "correlation-id",
        correlationId.getBytes(StandardCharsets.UTF_8)
);

kafkaTemplate.send(record);
```

Downstream services can read the correlation ID and propagate it when publishing related events.

### 15.5 Order ID vs Event ID vs Correlation ID

| Identifier | Purpose |
|---|---|
| Order ID | Identifies a business entity |
| Event ID | Identifies an individual event |
| Correlation ID | Associates related operations or events |
| Kafka key | Influences partition routing and record grouping |
| Kafka offset | Identifies a record position within a partition |

These identifiers serve different purposes.

Multiple events may share the same order ID and correlation ID while having different event IDs.

A correlation ID is not a replacement for an idempotency mechanism.

It is also not equivalent to a complete distributed tracing solution.

Correlation ID propagation is introduced theoretically in this lab.

## 16. Event Contract Design Considerations

### 16.1 Separate Event Models

In this lab, each microservice maintains its own `OrderEvent` definition.

Advantages:

- Independent deployment
- Reduced direct Java class dependencies
- Freedom to define local application models

Challenges:

- Event contract compatibility must be maintained.
- Producer and consumer models may evolve differently.
- Incompatible changes can cause deserialization failures.

Alternative approaches include:

- Shared event contract libraries
- JSON Schema
- Avro
- Protobuf
- Schema Registry

These approaches introduce different levels of coupling, validation, and schema evolution support.

### 16.2 Schema Evolution

Event structures may change over time.

Original event:

```json
{
  "orderId": "101",
  "status": "CREATED"
}
```

Extended event:

```json
{
  "orderId": "101",
  "status": "CREATED",
  "currency": "TRY"
}
```

Adding optional fields may be compatible with existing consumers, depending on their deserializer configuration and event contract.

Removing required fields, renaming fields, or changing field types can introduce compatibility problems.

Event contract changes should be evaluated carefully.

### 16.3 Request DTO vs Kafka Event

The same `OrderEvent` record is used as the HTTP request body and Kafka event model in this lab.

In production applications, these responsibilities may be separated.

```text
CreateOrderRequest
        │
        ▼
Business Logic
        │
        ▼
Order Entity
        │
        ▼
OrderCreatedEvent
        │
        ▼
Kafka
```

An HTTP request represents an external operation request.

A Kafka event generally represents a fact or state change that other applications may consume.

Separating these models can prevent HTTP API changes from directly affecting event contracts.

## 17. Comparison with Previous Labs

| Feature | Lab 01 | Lab 02 | Lab 03 | Lab 04 |
|---|---|---|---|---|
| Basic producer and consumer | Yes | Yes | Yes | Yes |
| String values | Yes | Yes | Yes | No |
| Kafka record keys | No | Yes | Yes | Yes |
| Multiple partitions | No | Yes | Yes | Yes |
| Consumer concurrency | No | No | Yes | Default |
| Structured Java events | No | No | No | Yes |
| JSON serialization | No | No | No | Yes |
| JSON deserialization | No | No | No | Yes |
| Event contract concepts | No | No | No | Yes |
| Poison pill concepts | No | No | No | Yes |
| Kafka headers concepts | No | No | No | Yes |
| Correlation ID concepts | No | No | No | Yes |

## 18. Implementation Status

### Practically Implemented

- Java record-based event models
- JSON event publishing
- JsonSerializer configuration
- JsonDeserializer configuration
- Consumer-specific event type configuration
- Structured HTTP request bodies
- JSON event consumption
- Kafka UI inspection

### Theoretical Extensions

- Poison pill records
- ErrorHandlingDeserializer
- Custom Kafka headers
- Correlation ID propagation
- Event contract evolution
- Alternative schema management approaches

The theoretical examples are included for educational purposes and were not executed as additional practical experiments.

## 19. Scope and Limitations

This lab intentionally focuses on structured event communication.

The following features are outside the implemented scope:

- Database persistence
- Request validation
- Real order creation business logic
- Actual notification delivery
- Inventory management
- Retry and recovery configuration
- Dead Letter Topic publishing
- Idempotent event processing
- Producer delivery confirmation
- Transactional event publishing
- Distributed tracing infrastructure
- Automated schema compatibility validation

These features will be explored in subsequent labs where appropriate.

## 20. Key Takeaways

- Kafka stores keys and values as serialized bytes.
- Serialization converts application objects into transferable data.
- Deserialization reconstructs application objects from received bytes.
- JsonSerializer enables structured Java objects to be published as JSON.
- JsonDeserializer converts JSON data into Java objects.
- Java records provide concise event models.
- Producers and consumers can define separate compatible Java classes.
- KafkaTemplate generic parameters represent key and value types.
- HTTP JSON conversion and Kafka JSON conversion are separate operations.
- Successful publishing does not guarantee successful consumption.
- Poison pill records can interrupt normal consumer processing.
- ErrorHandlingDeserializer enables deserialization failures to participate in Spring Kafka error handling.
- Kafka headers carry additional record metadata.
- Correlation IDs help associate related operations across microservices.
- Event contract compatibility is essential for reliable communication.

## 21. Next Lab

### Lab 05 — Multiple Topics & Event Types

The next lab explores how event-driven applications organize different business events.

Topics include:

- Multiple Kafka topics
- Multiple event models
- OrderCreatedEvent
- OrderCancelledEvent
- Topic-per-event-type architecture
- Multiple event types within a single topic
- Consumer subscriptions
- Event routing
- Topic design trade-offs

The objective is to understand how Kafka topics should be organized according to business requirements rather than simply creating a new topic for every operation.