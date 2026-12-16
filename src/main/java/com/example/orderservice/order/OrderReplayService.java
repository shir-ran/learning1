package com.example.orderservice.order;

import java.sql.Timestamp;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderReplayService {

    private final JdbcTemplate jdbc;

    public OrderReplayService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public boolean apply(OrderCreated event, OrderReplayRequest target) {
        if (event.totalAmount().longValue() > 250L) {
            return false; // The live consumer excludes these orders from its projection.
        }

        int inserted = jdbc.update("""
                INSERT INTO %s (event_id)
                VALUES (?)
                ON CONFLICT (event_id) DO NOTHING
                """.formatted(target.qualifiedProcessedEventTable()), event.eventId());

        if (inserted == 0) {
            return false;
        }

        jdbc.update("""
                INSERT INTO %s
                    (order_id, event_id, customer_id, total_amount, created_at)
                VALUES (?, ?, ?, ?, ?)
                """.formatted(target.qualifiedProjectionTable()),
                event.orderId(),
                event.eventId(),
                event.customerId(),
                event.totalAmount(),
                Timestamp.from(event.occurredAt()));
        return true;
    }
}
