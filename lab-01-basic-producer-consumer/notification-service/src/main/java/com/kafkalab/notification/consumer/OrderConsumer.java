package com.kafkalab.notification.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {

    @KafkaListener(topics = "lab01-order-created")
    public void receiveOrder(String product) {
        System.out.println("Received order: " + product);
    }
}