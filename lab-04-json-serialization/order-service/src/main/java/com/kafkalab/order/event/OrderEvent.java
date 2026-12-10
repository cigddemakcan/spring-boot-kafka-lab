package com.kafkalab.order.event;

import java.math.BigDecimal;

public record OrderEvent(
        String orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {
}