package com.example.orderservice.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
public class OutboxEventRepository {
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public OutboxEventRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public void insert(OrderCreated event)  {
        String payload = null;
        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize outbox event", e);
        }
        String sql = "INSERT INTO outbox_event (event_id, aggregate_id, aggregate_type, event_type, payload, occurred_at) VALUES (?, ?, ?, ?, CAST(? AS JSONB), ?)";
        jdbcTemplate.update(sql,
                event.eventId(),
                event.orderId(),
                "Order",
                "OrderCreated",
                payload,
                Timestamp.from(event.occurredAt())
        );
    }

    public Optional<PendingOutboxEvent> findNextPending(){
        String sql = "SELECT event_id, payload::text AS payload FROM outbox_event WHERE published_at IS NULL AND event_type = 'OrderCreated' ORDER BY created_at, event_id LIMIT 1";
        return jdbcTemplate.query(sql, rs -> {
            if (rs.next()) {
                return Optional.of(new PendingOutboxEvent(
                        UUID.fromString(rs.getString("event_id")),
                        rs.getString("payload")
                ));
            } else {
                return Optional.empty();
            }
        });
    }

    public int markAsPublished(UUID uuid) {
        String sql = "UPDATE outbox_event\n" +
                "SET published_at = CURRENT_TIMESTAMP\n" +
                "WHERE event_id = ?\n" +
                "  AND published_at IS NULL";
        return jdbcTemplate.update(sql, uuid);
    }

    public Optional<Timestamp> findPublishedAtByEventId(UUID eventId) {
        String sql = "SELECT published_at FROM outbox_event WHERE event_id = ?";
        return jdbcTemplate.query(sql, rs -> {
            if (rs.next()) {
                return Optional.ofNullable(rs.getTimestamp("published_at"));
            } else {
                return Optional.empty();
            }
        }, eventId);
    }

    public boolean isEventPublished(UUID eventId) {
        String sql = "SELECT published_at FROM outbox_event WHERE event_id = ?";
        return jdbcTemplate.query(sql, rs -> {
            if (rs.next()) {
                return rs.getTimestamp("published_at") != null;
            } else {
                return false;
            }
        }, eventId);
    }

    public Optional<PendingOutboxEvent> lockNextPending(){
        String sql = "SELECT event_id, payload::text AS payload FROM outbox_event WHERE published_at IS NULL AND event_type = 'OrderCreated' ORDER BY created_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED";
        return jdbcTemplate.query(sql, rs -> {
            if (rs.next()) {
                return Optional.of(new PendingOutboxEvent(
                        UUID.fromString(rs.getString("event_id")),
                        rs.getString("payload")
                ));
            } else {
                return Optional.empty();
            }
        });

    }

    public OutboxBacklog readBacklog(){
        String sql = "SELECT COUNT(*) AS pending_count, MIN(created_at) AS oldest_pending_at, COALESCE(EXTRACT(EPOCH FROM (statement_timestamp() - MIN(created_at))),0)::double precision AS oldest_pending_seconds FROM outbox_event WHERE published_at IS NULL AND event_type = 'OrderCreated'";
        return jdbcTemplate.query(sql, rs -> {
            if (rs.next()) {
                long pendingCount = rs.getLong("pending_count");
                double oldestPendingSeconds = rs.getDouble("oldest_pending_seconds");
                Timestamp oldestPendingAtTimestamp = rs.getTimestamp("oldest_pending_at");
                Instant oldestPendingAt = oldestPendingAtTimestamp != null ? oldestPendingAtTimestamp.toInstant() : null;
                return new OutboxBacklog(pendingCount, oldestPendingAt, oldestPendingSeconds);
            } else {
                return new OutboxBacklog(0, null, 0);
            }
        });

    }
}
