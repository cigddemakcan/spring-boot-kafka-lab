package com.kafkalab.order.dto;

import java.math.BigDecimal;

public record CreateOrderRequest(
        Long customerId,
        String product,
        BigDecimal price
) {}