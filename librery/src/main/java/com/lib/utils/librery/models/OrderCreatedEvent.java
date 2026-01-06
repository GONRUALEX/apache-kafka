package com.lib.utils.librery.models;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderCreatedEvent(
    String orderId,
    String customerId,
    BigDecimal amount,
    Instant occuredAt
) {}
