package com.networkmonitoring.common.message;

import com.fasterxml.jackson.databind.JsonNode;

public record Message(
        String messageId,
        String correlationId,
        MessageType type,
        String deviceId,
        long timestamp,
        JsonNode payload
) {
}