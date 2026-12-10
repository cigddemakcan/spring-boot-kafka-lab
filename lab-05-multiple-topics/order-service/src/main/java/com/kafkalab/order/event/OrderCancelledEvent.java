package com.kafkalab.order.event;

public record OrderCancelledEvent(
        String orderId,
        Long customerId,
        String reason
) {
}