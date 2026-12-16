package com.example.orderservice.order;

import java.math.BigDecimal;
import java.util.Objects;

public record StrictOrderCreatedV2(
        String eventId,
        String orderId,
        String customerId,
        BigDecimal totalAmount,
        String occurredAt,
        String currency
) {

    public StrictOrderCreatedV2 {
        Objects.requireNonNull(currency, "currency is required");
    }

}
