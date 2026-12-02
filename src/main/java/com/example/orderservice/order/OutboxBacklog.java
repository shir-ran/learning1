package com.example.orderservice.order;

import java.time.Instant;

public record OutboxBacklog(
        long pendingCount,
        Instant oldestPendingAt,
        double oldestPendingSeconds
) {}
