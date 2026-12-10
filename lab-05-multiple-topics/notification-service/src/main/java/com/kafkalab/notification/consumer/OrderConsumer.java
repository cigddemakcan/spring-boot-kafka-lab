package com.kafkalab.notification.consumer;

import com.kafkalab.notification.event.OrderCreatedEvent;
import com.kafkalab.notification.event.OrderCancelledEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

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