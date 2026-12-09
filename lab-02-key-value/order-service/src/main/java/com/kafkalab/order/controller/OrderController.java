package com.kafkalab.order.controller;

import com.kafkalab.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public void createOrder(
            @RequestParam String orderId,
            @RequestParam String status) {

        orderService.createOrder(orderId, status);
    }
}