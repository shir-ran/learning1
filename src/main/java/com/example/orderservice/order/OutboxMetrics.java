package com.example.orderservice.order;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.stereotype.Component;

@Component
public class OutboxMetrics implements MeterBinder {

    private final OutboxEventRepository repository;

    public OutboxMetrics(OutboxEventRepository outboxEventRepository) {
        this.repository = outboxEventRepository;
    }

    @Override
    public void bindTo(io.micrometer.core.instrument.MeterRegistry meterRegistry) {
        Gauge.builder("outbox.pending.count", repository,
                        repo -> repo.readBacklog().pendingCount())
                .description("Number of pending outbox events")
                .register(meterRegistry);

        Gauge.builder("outbox.pending.oldest.age", repository,
                        repo -> repo.readBacklog().oldestPendingSeconds())
                .description("Age of the oldest pending outbox event")
                .baseUnit("seconds")
                .register(meterRegistry);
    }
}
