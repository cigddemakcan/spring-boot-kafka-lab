package com.kafkalab.order.controller;

import com.kafkalab.order.event.OrderEvent;
import com.kafkalab.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(@RequestBody OrderEvent event) {
        orderService.createOrder(event);
    }
}