package com.kafkalab.order.service;

import com.kafkalab.order.event.OrderCreatedEvent;
import com.kafkalab.order.event.OrderCancelledEvent;
import com.kafkalab.order.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderProducer orderProducer;

    public void createOrder(OrderCreatedEvent event) {
        orderProducer.sendCreatedOrder(event);
    }

    public void cancelOrder(OrderCancelledEvent event) {
        orderProducer.sendCancelledOrder(event);
    }
}