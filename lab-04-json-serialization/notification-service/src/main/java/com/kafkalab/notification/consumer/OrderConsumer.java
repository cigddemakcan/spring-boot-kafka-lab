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