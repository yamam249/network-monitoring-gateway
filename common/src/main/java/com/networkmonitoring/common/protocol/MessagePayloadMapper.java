
package com.networkmonitoring.common.protocol;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.networkmonitoring.common.message.MessageType;
import com.networkmonitoring.common.model.*;

import java.util.Objects;

public final class MessagePayloadMapper {

    private final ObjectMapper objectMapper;

    public MessagePayloadMapper() {
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Converts a Java data model into a JSON payload.
     *
     * The expected model class depends on the message type.
     */
    public JsonNode toPayload(MessageType type, Object data) {

        Objects.requireNonNull(type, "Message type must not be null");

        // HEARTBEAT does not require a separate data model.
        if (type == MessageType.HEARTBEAT) {

            if (data != null) {
                throw new IllegalArgumentException(
                        "HEARTBEAT must have an empty payload"
                );
            }

            return objectMapper.createObjectNode();
        }

        Class<?> expectedType = getPayloadClass(type);

        if (data == null) {
            throw new IllegalArgumentException(
                    "Payload data must not be null for " + type
            );
        }

        if (!expectedType.isInstance(data)) {
            throw new IllegalArgumentException(
                    "Invalid payload class for " + type +
                    ". Expected " + expectedType.getSimpleName() +
                    " but received " + data.getClass().getSimpleName()
            );
        }

        return objectMapper.valueToTree(data);
    }

    /**
     * Converts a JSON payload into its corresponding Java data model.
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
                    "Use validateHeartbeatPayload() for HEARTBEAT messages"
            );
        }

        Class<?> expectedType = getPayloadClass(type);

        if (!expectedType.equals(targetType)) {
            throw new IllegalArgumentException(
                    "Invalid target class for " + type +
                    ". Expected " + expectedType.getSimpleName() +
                    " but received " + targetType.getSimpleName()
            );
        }

        if (payload == null || !payload.isObject()) {
            throw new IllegalArgumentException(
                    "Payload must be a valid JSON object"
            );
        }

        return objectMapper.treeToValue(payload, targetType);
    }

    /**
     * Checks that a HEARTBEAT contains an empty JSON object.
     */
    public void validateHeartbeatPayload(JsonNode payload) {

        if (payload == null || !payload.isObject() || !payload.isEmpty()) {
            throw new IllegalArgumentException(
                    "HEARTBEAT payload must be an empty JSON object"
            );
        }
    }

    /**
     * Returns the Java model associated with each message type.
     */
    private Class<?> getPayloadClass(MessageType type) {

        return switch (type) {

            case REGISTER ->
                    DeviceInfo.class;

            case REGISTER_ACK ->
                    RegistrationAckData.class;

            case METRIC ->
                    MetricData.class;

            case ALERT ->
                    AlertData.class;

            case COMMAND ->
                    CommandData.class;

            case ACK ->
                    AcknowledgementData.class;

            case DISCONNECT ->
                    DisconnectData.class;

            case ERROR ->
                    ErrorData.class;

            case HEARTBEAT ->
                    Void.class;
        };
    }
}
