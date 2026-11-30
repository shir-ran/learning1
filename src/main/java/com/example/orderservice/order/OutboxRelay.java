package com.example.orderservice.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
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

    public OutboxRelay(OutboxEventRepository outboxEventRepository, OrderEventPublisher orderEventPublisher, ObjectMapper mapper) {
        this.outboxEventRepository = outboxEventRepository;
        this.orderEventPublisher = orderEventPublisher;
        this.mapper = mapper;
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
                orderEventPublisher.publish(order).get(12, TimeUnit.SECONDS);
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
            } catch (ExecutionException e) {
                System.err.println("Failed to publish event to Kafka: " + e.getMessage());
                throw new RuntimeException(e);
            } catch (InterruptedException e) {
                System.err.println("Thread was interrupted while waiting for Kafka publish to complete: " + e.getMessage());
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (TimeoutException e) {
                System.err.println("Timeout while waiting for Kafka publish to complete: " + e.getMessage());
                throw new RuntimeException(e);
            }

        }
    }
}
