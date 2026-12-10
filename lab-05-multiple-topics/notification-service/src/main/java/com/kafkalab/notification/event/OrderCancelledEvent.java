package com.kafkalab.notification.event;

public record OrderCancelledEvent(
        String orderId,
        Long customerId,
        String reason
) {
}