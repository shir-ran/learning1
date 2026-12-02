package com.example.orderservice.order;


import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;


import java.math.BigDecimal;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({OutboxEventRepository.class, OutboxRelay.class,
        OutboxEventRepositoryIntegrationTest.MetricsTestConfiguration.class})
@ImportAutoConfiguration(JacksonAutoConfiguration.class)
@Testcontainers
class OutboxEventRepositoryIntegrationTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class MetricsTestConfiguration {
        @Bean
        SimpleMeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Autowired
    private MeterRegistry meterRegistry;

    private ObjectMapper mapper = new ObjectMapper();

    @Autowired
    private OutboxEventRepository repository;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private OutboxRelay relay;

    @MockitoBean
    private OrderEventPublisher publisher;

    @Container
    static final PostgreSQLContainer postgres =
            new PostgreSQLContainer("postgres:16-alpine");

    @DynamicPropertySource
    static void configureKafka(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    private void createMockTable() throws SQLException {
        jdbcTemplate.execute("CREATE TABLE outbox_event (" +
                    "event_id UUID PRIMARY KEY, " +
                    "aggregate_id UUID, " +
                    "aggregate_type VARCHAR(255), " +
                    "event_type VARCHAR(255), " +
                    "payload JSONB, " +
                    "occurred_at TIMESTAMP, " +
                    "published_at TIMESTAMP, " +
                    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP" +
                    ")");
    }

    private void insertMockRow(UUID eventId, UUID aggregateId, String eventType, String payload, Timestamp occurredAt, Timestamp publishedAt) {
        jdbcTemplate.update("INSERT INTO outbox_event (event_id, aggregate_id, aggregate_type, event_type, payload, occurred_at, published_at) " +
                        "VALUES (?, ?, 'Order', ?, CAST(? AS JSONB), ?, ?)",
                eventId, aggregateId, eventType, payload, occurredAt, publishedAt);
    }

    @Test
    void insertAddsEventToDatabase() {
        OrderCreated event = new OrderCreated(UUID.randomUUID(), UUID.randomUUID(), "test-customer", BigDecimal.valueOf(53.59), Instant.now());
        repository.insert(event);

        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE event_id = ?", Integer.class, event.eventId());
        assertNotNull(count);
        assertEquals(1, count);
    }

    @Test
    void findNextPendingReturnsPendingEvent() {
        UUID eventId = UUID.randomUUID();
        UUID aggregateId = UUID.randomUUID();
        String payload = "{\"orderId\": \"" + aggregateId + "\"}";
        insertMockRow(eventId, aggregateId, "OrderCreated", payload, Timestamp.from(Instant.now()), null);

        Optional<PendingOutboxEvent> result = repository.findNextPending();

        assertTrue(result.isPresent());
        assertEquals(eventId, result.get().eventId());
        assertEquals(payload, result.get().payload());
    }

    @Test
    void findNextPendingReturnsEmptyWhenNoPendingEvent() {
        UUID eventId = UUID.randomUUID();
        UUID aggregateId = UUID.randomUUID();
        String payload = "{\"orderId\":\" " + aggregateId + "\"}";
        insertMockRow(eventId, aggregateId, "OrderCreated", payload, Timestamp.from(Instant.now()), Timestamp.from(Instant.now().plusMillis(3)));
        Optional<PendingOutboxEvent> result = repository.findNextPending();
        assertTrue(result.isEmpty());
    }

    @Test
    void findNextReturnsTheOldestPendingEvent() {
        UUID eventId1 = UUID.randomUUID();
        UUID aggregateId1 = UUID.randomUUID();
        String payload1 = "{\"orderId\":\" " + aggregateId1 + "\"}";
        insertMockRow(eventId1, aggregateId1, "OrderCreated", payload1, Timestamp.from(Instant.now()), null);

        UUID eventId2 = UUID.randomUUID();
        UUID aggregateId2 = UUID.randomUUID();
        String payload2 = "{\"orderId\":\" " + aggregateId2 + "\"}";
        insertMockRow(eventId2, aggregateId2, "OrderCreated", payload2, Timestamp.from(Instant.now().plusMillis(1)), null);

        jdbcTemplate.update(
                "UPDATE outbox_event SET created_at = ? WHERE event_id = ?",
                Timestamp.from(Instant.parse("2026-01-01T00:00:00Z")),
                eventId1
        );
        jdbcTemplate.update(
                "UPDATE outbox_event SET created_at = ? WHERE event_id = ?",
                Timestamp.from(Instant.parse("2026-01-01T00:00:01Z")),
                eventId2
        );

        Optional<PendingOutboxEvent> result = repository.findNextPending();

        assertTrue(result.isPresent());
        assertEquals(eventId1, result.get().eventId());
    }

    @Test
    void countsFailedPublishButNotSuccessfulRetry() throws JsonProcessingException {
        UUID eventId1 = UUID.randomUUID();
        OrderCreated order = new OrderCreated(eventId1, UUID.randomUUID(), "test-customer", BigDecimal.valueOf(100.00), Instant.now());
        repository.insert(order);

        var publishFailures = meterRegistry.get("outbox.relay.publish.failures").counter();
        double failuresBefore = publishFailures.count();

        when(publisher.publish(any(OrderCreated.class))).thenReturn(CompletableFuture.failedFuture(new RuntimeException("Kafka unavailable")));
        var failure = assertThrows(RuntimeException.class, relay::publishNextPendingEvent);
        assertEquals("Kafka unavailable", failure.getCause().getCause().getMessage());
        assertEquals(failuresBefore + 1, publishFailures.count());

        assertFalse(repository.isEventPublished(eventId1));
        assertEquals(eventId1, repository.findNextPending().orElseThrow().eventId());

        when(publisher.publish(any(OrderCreated.class))).thenReturn(CompletableFuture.completedFuture(null));
        relay.publishNextPendingEvent();
        assertEquals(failuresBefore + 1, publishFailures.count());
        assertTrue(repository.isEventPublished(eventId1));
        verify(publisher, times(2)).publish(eq(order));
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void secondWorkerSkipsRowLockedByFirstWorker() throws Exception {
        var event = new OrderCreated(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "concurrent-relay-test",
                new BigDecimal("49.90"),
                Instant.now()
        );

        // Starts at 1. When A calls publish(), the mock counts down to 0,
        // which lets the main test thread proceed.
        var aReachedPublish = new CountDownLatch(1);

        // Starts incomplete. A will wait on this future inside the relay,
        // keeping its database transaction open and the row locked.
        var acknowledgement =
                new CompletableFuture<SendResult<String, OrderCreated>>();

        when(publisher.publish(any(OrderCreated.class))).thenAnswer(invocation -> {
            // The relay selects and locks the row before calling publish().
            aReachedPublish.countDown();
            return acknowledgement;
        });

        // NOT_SUPPORTED disables the default @JdbcTest transaction for this
        // method. The insert commits, so both worker threads can see the row.
        repository.insert(event);

        try (var workers = Executors.newFixedThreadPool(2)) {
            try {
                // Calling the Spring-injected relay opens a transaction on A's thread.
                var workerA = workers.submit(relay::publishNextPendingEvent);

                // Wait for a specific event instead of guessing with Thread.sleep().
                assertTrue(aReachedPublish.await(5, TimeUnit.SECONDS),
                        "Worker A never reached publish()");

                // A still has no acknowledgement. B opens a separate transaction
                // and should skip A's locked row, find no other work, and return.
                var workerB = workers.submit(relay::publishNextPendingEvent);
                workerB.get(5, TimeUnit.SECONDS);

                assertFalse(workerA.isDone(),
                        "Worker A should still be waiting for acknowledgement");
                verify(publisher, times(1)).publish(any(OrderCreated.class));

                // Simulate a successful acknowledgement. The relay only checks
                // whether the future succeeded, so no SendResult is needed here.
                acknowledgement.complete(null);

                // Wait for the proxied call to return, including its DB commit.
                workerA.get(5, TimeUnit.SECONDS);

                assertTrue(repository.isEventPublished(event.eventId()),
                        "Worker A should have committed published_at");
            } finally {
                // Release A even if B times out or an assertion fails.
                acknowledgement.complete(null);
            }
        } finally {
            // The fixture was committed, so the usual test rollback won't remove it.
            // The executor has closed by this point, so neither worker is using it.
            jdbcTemplate.update(
                    "DELETE FROM outbox_event WHERE event_id = ?",
                    event.eventId()
            );
        }
    }

    @Test
    void testEmptyOutbox() {
        var result = repository.readBacklog();
        assertEquals(null, result.oldestPendingAt());
        assertEquals(0, result.oldestPendingSeconds());
        assertEquals(0, result.pendingCount());
    }

    @Test
    void testNonEmptyOutbox() {
        UUID eventId1 = UUID.randomUUID();
        UUID aggregateId1 = UUID.randomUUID();
        String payload1 = "{\"orderId\":\" " + aggregateId1 + "\"}";
        Instant oldestPendingAt = Instant.now().minusSeconds(60);
        insertMockRow(eventId1, aggregateId1, "OrderCreated", payload1, Timestamp.from(oldestPendingAt), null);

        UUID eventId2 = UUID.randomUUID();
        UUID aggregateId2 = UUID.randomUUID();
        String payload2 = "{\"orderId\":\" " + aggregateId2 + "\"}";
        insertMockRow(eventId2, aggregateId2, "OrderCreated", payload2, Timestamp.from(Instant.now().minusSeconds(10)), null);

        UUID eventId3 = UUID.randomUUID();
        UUID aggregateId3 = UUID.randomUUID();
        String payload3 = "{\"orderId\":\" " + aggregateId2 + "\"}";
        insertMockRow(eventId3, aggregateId3, "OrderCreated", payload3, Timestamp.from(Instant.now().minusSeconds(100)), Timestamp.from(Instant.now().minusSeconds(90)));

        jdbcTemplate.update(
                "UPDATE outbox_event SET created_at = ? WHERE event_id = ?",
                Timestamp.from(oldestPendingAt),
                eventId1
        );
        jdbcTemplate.update(
                "UPDATE outbox_event SET created_at = ? WHERE event_id = ?",
                Timestamp.from(Instant.now().minusSeconds(10)),
                eventId2
        );

        var result = repository.readBacklog();
        //assert(oldestPendingAt, result.oldestPendingAt());
        assertTrue(oldestPendingAt.plusSeconds(1).isAfter(result.oldestPendingAt()));
        assertTrue(oldestPendingAt.minusSeconds(1).isBefore(result.oldestPendingAt()));
        assertTrue(60 < result.oldestPendingSeconds());
        assertTrue(61 > result.oldestPendingSeconds());
        assertEquals(2, result.pendingCount());
    }
}
