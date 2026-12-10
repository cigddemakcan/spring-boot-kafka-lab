package com.kafkalab.notification.event;

import java.math.BigDecimal;

public record OrderEvent(
        String orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {
}