package com.kafkalab.notification.event;

import java.math.BigDecimal;

public record OrderEvent(
        Long orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {}