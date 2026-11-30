package com.example.orderservice.order;

import java.util.UUID;

public record PendingOutboxEvent(UUID eventId, String payload){}
