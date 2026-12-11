package com.kafkalab.notification.consumer;

import com.kafkalab.notification.event.OrderEvent;
import com.kafkalab.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
@Component
@RequiredArgsConstructor
public class OrderConsumer {

    private final NotificationService notificationService;

    @KafkaListener(topics = "lab06-order-created")
    public void receiveOrder(OrderEvent event) {
        notificationService.createNotification(event);
    }
}