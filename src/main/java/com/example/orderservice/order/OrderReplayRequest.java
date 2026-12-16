package com.example.orderservice.order;

import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.PositiveOrZero;

import java.util.Map;

public record OrderReplayRequest(
        @NotNull @Pattern(regexp = IDENTIFIER) String schema,
        @NotNull @Pattern(regexp = IDENTIFIER) String processedEventTable,
        @NotNull @Pattern(regexp = IDENTIFIER) String projectionTable,
        @NotEmpty Map<@PositiveOrZero Integer, @NotNull @PositiveOrZero Long> cutoffOffsets
) {
    private static final String IDENTIFIER = "[a-z][a-z0-9_]{0,62}";

    String qualifiedProcessedEventTable() {
        return qualifiedTable(processedEventTable);
    }

    String qualifiedProjectionTable() {
        return qualifiedTable(projectionTable);
    }

    private String qualifiedTable(String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }
}
