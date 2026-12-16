package com.example.orderservice.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.JacksonUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class OrderCreatedCompatibilityTest {


    @Test
    void testDeserializeV2EventWithV1Schema() throws JsonProcessingException {
        ObjectMapper objectMapper = JacksonUtils.enhancedObjectMapper();
        JsonNode event2 = objectMapper.readTree("""
            {
                    "eventId": "e9a4a325-f165-4b24-bcde-0be1aeb4c323",
                    "orderId": "62632bfa-7821-47ab-ad5f-58c188870093",
                    "customerId": "schema-test-customer",
                    "totalAmount": 49.90,
                    "occurredAt": "2026-01-01T10:00:00Z",
                    "currency": "USD"
                }
            """);
        // Deserialize the V2 event using the V1 schema
        OrderCreatedV1 orderCreated = objectMapper.convertValue(event2, OrderCreatedV1.class);

        // Assert that the deserialization was successful and the fields are correct
        assert orderCreated.eventId() != null;
        assert orderCreated.orderId() != null;
        assert orderCreated.customerId() != null;
        assert orderCreated.totalAmount() != null;
        assert orderCreated.occurredAt() != null;
    }

    @Test
    void productionReaderAcceptsV1PayloadWithoutCurrency() throws JsonProcessingException {
        ObjectMapper objectMapper = JacksonUtils.enhancedObjectMapper();


        JsonNode event1 = objectMapper.readTree("""
            {
                    "eventId": "e9a4a325-f165-4b24-bcde-0be1aeb4c323",
                    "orderId": "62632bfa-7821-47ab-ad5f-58c188870093",
                    "customerId": "schema-test-customer",
                    "totalAmount": 49.90,
                    "occurredAt": "2026-01-01T10:00:00Z"
                }
            """);
        OrderCreated event = objectMapper.treeToValue(event1, OrderCreated.class);

        assertThat(event.eventId()).isEqualTo(UUID.fromString("e9a4a325-f165-4b24-bcde-0be1aeb4c323"));
        assertThat(event.orderId()).isEqualTo(UUID.fromString("62632bfa-7821-47ab-ad5f-58c188870093"));
        assertThat(event.customerId()).isEqualTo("schema-test-customer");
        assertThat(event.totalAmount()).isEqualByComparingTo("49.90");
        assertThat(event.occurredAt()).isEqualTo(Instant.parse("2026-01-01T10:00:00Z"));
        assertThat(event.currency()).isNull();
    }

    @Test
    void testDeserializeWithChangedFieldName() throws JsonProcessingException {
        ObjectMapper objectMapper = JacksonUtils.enhancedObjectMapper();
        JsonNode event = objectMapper.readTree("""
            {
                    "eventId": "e9a4a325-f165-4b24-bcde-0be1aeb4c323",
                    "orderId": "62632bfa-7821-47ab-ad5f-58c188870093",
                    "customerId": "schema-test-customer",
                    "amount": 49.90,
                    "occurredAt": "2026-01-01T10:00:00Z",
                    "currency": "USD"
                }
            """);
        // Deserialize the V2 event using the V1 schema
        OrderCreated orderCreated = objectMapper.convertValue(event, OrderCreated.class);

        // Assert that the deserialization was successful and the fields are correct
        assert orderCreated.eventId() != null;
        assert orderCreated.orderId() != null;
        assert orderCreated.customerId() != null;
        assert orderCreated.occurredAt() != null;


        assert orderCreated.totalAmount() == null;
    }

    @Test
    void testDeserializeStrictV2EventWithV1Schema() throws JsonProcessingException {
        ObjectMapper objectMapper = JacksonUtils.enhancedObjectMapper();
        JsonNode event2 = objectMapper.readTree("""
            {
                    "eventId": "e9a4a325-f165-4b24-bcde-0be1aeb4c323",
                    "orderId": "62632bfa-7821-47ab-ad5f-58c188870093",
                    "customerId": "schema-test-customer",
                    "totalAmount": 49.90,
                    "occurredAt": "2026-01-01T10:00:00Z",
                    "currency": "USD"
                }
            """);
        // Deserialize the V2 event using the V1 schema
        OrderCreatedV1 orderCreated = objectMapper.convertValue(event2, OrderCreatedV1.class);

        // Assert that the deserialization was successful and the fields are correct
        assert orderCreated.eventId() != null;
        assert orderCreated.orderId() != null;
        assert orderCreated.customerId() != null;
        assert orderCreated.totalAmount() != null;
        assert orderCreated.occurredAt() != null;
    }

    @Test
    void testDeserializeV1EventWithStrictV2Schema() throws JsonProcessingException {
        ObjectMapper objectMapper = JacksonUtils.enhancedObjectMapper();


        JsonNode event1 = objectMapper.readTree("""
            {
                    "eventId": "e9a4a325-f165-4b24-bcde-0be1aeb4c323",
                    "orderId": "62632bfa-7821-47ab-ad5f-58c188870093",
                    "customerId": "schema-test-customer",
                    "totalAmount": 49.90,
                    "occurredAt": "2026-01-01T10:00:00Z"
                }
            """);
        // Deserialize the V1 event using the V2 schema
        assertThrows(IllegalArgumentException.class, () -> {
            // This should throw an exception because the currency field is required in StrictOrderCreatedV2
            objectMapper.convertValue(event1, StrictOrderCreatedV2.class);
        });
    }

    private record OrderCreatedV1(
            UUID eventId,
            UUID orderId,
            String customerId,
            BigDecimal totalAmount,
            Instant occurredAt
    ) {}
}
