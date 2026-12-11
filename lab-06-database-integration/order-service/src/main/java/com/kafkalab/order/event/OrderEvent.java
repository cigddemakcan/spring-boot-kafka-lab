package com.kafkalab.order.event;

import java.math.BigDecimal;

public record OrderEvent(
        Long orderId,
        Long customerId,
        String product,
        BigDecimal price,
        String status
) {}