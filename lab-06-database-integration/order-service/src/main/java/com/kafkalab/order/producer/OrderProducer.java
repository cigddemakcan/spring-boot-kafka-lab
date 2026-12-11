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
                "lab06-order-created",
                event.orderId().toString(),
                event
        );
    }
}