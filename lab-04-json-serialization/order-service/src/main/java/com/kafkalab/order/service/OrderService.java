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