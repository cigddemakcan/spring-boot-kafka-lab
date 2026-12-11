package com.kafkalab.order.service;

import com.kafkalab.order.dto.CreateOrderRequest;
import com.kafkalab.order.entity.Order;
import com.kafkalab.order.event.OrderEvent;
import com.kafkalab.order.producer.OrderProducer;
import com.kafkalab.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderProducer orderProducer;

    public void createOrder(CreateOrderRequest request) {

        Order order = new Order();

        order.setCustomerId(request.customerId());
        order.setProduct(request.product());
        order.setPrice(request.price());
        order.setStatus("CREATED");

        Order savedOrder = orderRepository.save(order);

        OrderEvent event = new OrderEvent(
                savedOrder.getId(),
                savedOrder.getCustomerId(),
                savedOrder.getProduct(),
                savedOrder.getPrice(),
                savedOrder.getStatus()
        );

        orderProducer.sendOrder(event);
    }
}