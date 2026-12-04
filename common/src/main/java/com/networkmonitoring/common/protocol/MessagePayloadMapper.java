
package com.networkmonitoring.common.protocol;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.networkmonitoring.common.message.MessageType;
import com.networkmonitoring.common.model.AcknowledgementData;
import com.networkmonitoring.common.model.AlertData;
import com.networkmonitoring.common.model.CommandData;
import com.networkmonitoring.common.model.DeviceInfo;
import com.networkmonitoring.common.model.DisconnectData;
import com.networkmonitoring.common.model.ErrorData;
import com.networkmonitoring.common.model.MetricData;
import com.networkmonitoring.common.model.RegistrationAckData;

import java.util.Objects;

public final class MessagePayloadMapper {

    private final ObjectMapper objectMapper;

    public MessagePayloadMapper() {
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Converts a Java model into the JSON payload associated
     * with a particular message type.
     */
    public JsonNode toPayload(MessageType type, Object data) {

        Objects.requireNonNull(type, "Message type must not be null");

        if (type == MessageType.HEARTBEAT) {

            if (data != null) {
                throw new IllegalArgumentException(
                        "HEARTBEAT must have an empty payload"
                );
            }

            return objectMapper.createObjectNode();
        }

        Class<?> expectedType = getPayloadClass(type);

        if (data == null || !expectedType.isInstance(data)) {
            throw new IllegalArgumentException(
                    "Invalid payload model for message type " + type
            );
        }

        JsonNode payload = objectMapper.valueToTree(data);

        validatePayloadFields(type, payload);

        return payload;
    }

    /**
     * Converts a JSON payload into its corresponding Java model.
     *
     * Required fields and their JSON types are checked before
     * Jackson performs deserialization.
     */
    public <T> T fromPayload(
            MessageType type,
            JsonNode payload,
            Class<T> targetType
    ) throws JsonProcessingException {

        Objects.requireNonNull(type, "Message type must not be null");
        Objects.requireNonNull(targetType, "Target type must not be null");

        if (type == MessageType.HEARTBEAT) {
            throw new IllegalArgumentException(
                    "Use validateHeartbeatPayload() for HEARTBEAT"
            );
        }

        Class<?> expectedType = getPayloadClass(type);

        if (!expectedType.equals(targetType)) {
            throw new IllegalArgumentException(
                    "Expected " + expectedType.getSimpleName()
                            + " for " + type
            );
        }

        validatePayloadFields(type, payload);

        return objectMapper.treeToValue(payload, targetType);
    }

    /**
     * HEARTBEAT must contain exactly an empty JSON object.
     */
    public void validateHeartbeatPayload(JsonNode payload) {

        if (payload == null || !payload.isObject() || !payload.isEmpty()) {
            throw new IllegalArgumentException(
                    "HEARTBEAT payload must be an empty JSON object"
            );
        }
    }

    private void validatePayloadFields(
            MessageType type,
            JsonNode payload
    ) {

        if (payload == null || !payload.isObject()) {
            throw new IllegalArgumentException(
                    "Payload must be a JSON object"
            );
        }

        switch (type) {

            case REGISTER -> {
                requireText(payload, "deviceName");
            }

            case REGISTER_ACK -> {
                requireText(payload, "status");
                requirePositiveInteger(payload, "heartbeatIntervalMs");
            }

            case METRIC -> {
                requirePercentage(payload, "cpuUsage");
                requirePercentage(payload, "memoryUsage");

                requireNonNegativeInteger(payload, "bytesReceived");
                requireNonNegativeInteger(payload, "bytesSent");
            }

            case ALERT -> {
                requireText(payload, "severity");
                requireText(payload, "code");
                requireText(payload, "description");
            }

            case COMMAND -> {
                requireText(payload, "commandId");
                requireText(payload, "command");
            }

            case ACK -> {
                requireText(payload, "commandId");
                requireText(payload, "status");
            }

            case DISCONNECT -> {
                requireText(payload, "reason");
            }

            case ERROR -> {
                requireText(payload, "code");
                requireText(payload, "description");
            }

            case HEARTBEAT -> validateHeartbeatPayload(payload);
        }
    }

    private void requireText(JsonNode payload, String fieldName) {

        JsonNode value = payload.get(fieldName);

        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException(
                    "Field '" + fieldName + "' must be a non-empty string"
            );
        }
    }

    private void requirePercentage(JsonNode payload, String fieldName) {

        JsonNode value = payload.get(fieldName);

        if (value == null || !value.isNumber()) {
            throw new IllegalArgumentException(
                    "Field '" + fieldName + "' must be numeric"
            );
        }

        double number = value.doubleValue();

        if (!Double.isFinite(number) || number < 0 || number > 100) {
            throw new IllegalArgumentException(
                    "Field '" + fieldName + "' must be between 0 and 100"
            );
        }
    }

    private void requireNonNegativeInteger(
            JsonNode payload,
            String fieldName
    ) {

        JsonNode value = payload.get(fieldName);

        if (value == null
                || !value.isIntegralNumber()
                || !value.canConvertToLong()
                || value.longValue() < 0) {

            throw new IllegalArgumentException(
                    "Field '" + fieldName + "' must be a non-negative integer"
            );
        }
    }

    private void requirePositiveInteger(
            JsonNode payload,
            String fieldName
    ) {

        JsonNode value = payload.get(fieldName);

        if (value == null
                || !value.isIntegralNumber()
                || !value.canConvertToLong()
                || value.longValue() <= 0) {

            throw new IllegalArgumentException(
                    "Field '" + fieldName + "' must be a positive integer"
            );
        }
    }

    private Class<?> getPayloadClass(MessageType type) {

        return switch (type) {

            case REGISTER -> DeviceInfo.class;

            case REGISTER_ACK -> RegistrationAckData.class;

            case METRIC -> MetricData.class;

            case ALERT -> AlertData.class;

            case COMMAND -> CommandData.class;

            case ACK -> AcknowledgementData.class;

            case DISCONNECT -> DisconnectData.class;

            case ERROR -> ErrorData.class;

            case HEARTBEAT -> Void.class;
        };
    }
}
