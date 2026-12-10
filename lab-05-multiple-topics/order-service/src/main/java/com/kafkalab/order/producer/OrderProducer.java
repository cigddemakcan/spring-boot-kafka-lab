package com.kafkalab.order.producer;

import com.kafkalab.order.event.OrderCreatedEvent;
import com.kafkalab.order.event.OrderCancelledEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendCreatedOrder(OrderCreatedEvent event) {
        kafkaTemplate.send(
                "lab05-order-created",
                event.orderId(),
                event
        );
    }

    public void sendCancelledOrder(OrderCancelledEvent event) {
        kafkaTemplate.send(
                "lab05-order-cancelled",
                event.orderId(),
                event
        );
    }
}