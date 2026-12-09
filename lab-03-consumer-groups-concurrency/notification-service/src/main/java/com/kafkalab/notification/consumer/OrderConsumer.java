package com.kafkalab.notification.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {

    @KafkaListener(
            topics = "lab03-order-events",
            groupId = "lab03-notification-group",
            concurrency = "3"
    )
    public void receiveOrder(ConsumerRecord<String, String> record) {

        System.out.println("Thread: " + Thread.currentThread().getName());
        System.out.println("Key: " + record.key());
        System.out.println("Value: " + record.value());
        System.out.println("Partition: " + record.partition());
        System.out.println("Offset: " + record.offset());
    }
}