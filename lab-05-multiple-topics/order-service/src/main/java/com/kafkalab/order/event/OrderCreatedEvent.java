package com.kafkalab.order.event;

import java.math.BigDecimal;

public record OrderCreatedEvent(
        String orderId,
        Long customerId,
        String product,
        BigDecimal price
) {
}