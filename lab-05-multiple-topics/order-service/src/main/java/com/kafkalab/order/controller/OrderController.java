package com.kafkalab.order.controller;

import com.kafkalab.order.event.OrderCreatedEvent;
import com.kafkalab.order.event.OrderCancelledEvent;
import com.kafkalab.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(@RequestBody OrderCreatedEvent event) {
        orderService.createOrder(event);
    }

    @PostMapping("/cancel")
    public void cancelOrder(@RequestBody OrderCancelledEvent event) {
        orderService.cancelOrder(event);
    }
}