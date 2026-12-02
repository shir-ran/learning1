package com.example.orderservice.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class OutboxRelay {
    private final OutboxEventRepository outboxEventRepository;
    private final OrderEventPublisher orderEventPublisher;
    private final ObjectMapper mapper;
    private final MeterRegistry meterRegistry;
    private final Counter publishFailures;

    public OutboxRelay(OutboxEventRepository outboxEventRepository, OrderEventPublisher orderEventPublisher, ObjectMapper mapper, MeterRegistry meterRegistry) {
        this.outboxEventRepository = outboxEventRepository;
        this.orderEventPublisher = orderEventPublisher;
        this.mapper = mapper;
        this.meterRegistry = meterRegistry;
        this.publishFailures = Counter.builder("outbox.relay.publish.failures")
                .description("Failed outbox relay attempts to publish to Kafka")
                .register(meterRegistry);
    }
    @Transactional
    public void publishNextPendingEvent() {
        Optional<PendingOutboxEvent> pendingEventOpt = outboxEventRepository.lockNextPending();
        if (pendingEventOpt.isEmpty()) {
            return;
        } else {
            PendingOutboxEvent pendingEvent = pendingEventOpt.get();
            try {
                OrderCreated order = mapper.readValue(pendingEvent.payload(), OrderCreated.class);
                try {
                    orderEventPublisher.publish(order).get(12, TimeUnit.SECONDS);
                } catch (ExecutionException | TimeoutException e) {
                    publishFailures.increment();
                    throw new RuntimeException(e);
                } catch (RuntimeException e) {
                    // The publisher can throw before returning a future.
                    publishFailures.increment();
                    throw e;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                int rowsUpdated = outboxEventRepository.markAsPublished(pendingEvent.eventId());
                if (rowsUpdated == 0) {
                    // Handle the case where the event was already marked as published by another process
                    System.err.println("Event was already marked as published: " + pendingEvent.eventId());
                } else if (rowsUpdated > 1) {
                    // This should not happen, log an error
                    System.err.println("Unexpected number of rows updated when marking event as published: " + rowsUpdated);
                }
            } catch (JsonProcessingException e) {
                System.err.println("Failed to deserialize outbox event payload: " + e.getMessage());
                throw new RuntimeException(e);
            }

        }
    }
}
