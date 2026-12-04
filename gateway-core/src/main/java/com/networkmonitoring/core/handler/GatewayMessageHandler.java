
package com.networkmonitoring.core.handler;

import com.fasterxml.jackson.core.JsonProcessingException;

import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.common.message.MessageType;

import com.networkmonitoring.common.model.AcknowledgementData;
import com.networkmonitoring.common.model.AlertData;
import com.networkmonitoring.common.model.CommandData;
import com.networkmonitoring.common.model.DeviceInfo;
import com.networkmonitoring.common.model.DisconnectData;
import com.networkmonitoring.common.model.ErrorData;
import com.networkmonitoring.common.model.MetricData;
import com.networkmonitoring.common.model.RegistrationAckData;

import com.networkmonitoring.common.protocol.MessagePayloadMapper;

import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.connection.DeviceConnection;
import com.networkmonitoring.core.device.DeviceSession;
import com.networkmonitoring.core.registry.DeviceRegistry;
import com.networkmonitoring.core.stats.GatewayStats;
import com.networkmonitoring.core.stats.GatewayStatsSnapshot;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.Set;

public final class GatewayMessageHandler {

    private final DeviceRegistry deviceRegistry;
    private final GatewayConfig config;
    private final GatewayStats stats;
    private final MessagePayloadMapper payloadMapper;
    private final Clock clock;

    // Tracks accepted connections so closure is counted only once.
    private final Set<String> acceptedConnections = ConcurrentHashMap.newKeySet();

    private final ConcurrentMap<String, String> registeredConnectionDevices = new ConcurrentHashMap<>();

    // Key: outer COMMAND messageId.
    private final ConcurrentMap<String, PendingCommand> pendingCommands = new ConcurrentHashMap<>();

    public GatewayMessageHandler(
            DeviceRegistry deviceRegistry,
            GatewayConfig config,
            GatewayStats stats,
            MessagePayloadMapper payloadMapper) {
        this(
                deviceRegistry,
                config,
                stats,
                payloadMapper,
                Clock.systemUTC());
    }

    // The Clock can be fixed in tests to verify timeout behavior.
    public GatewayMessageHandler(
            DeviceRegistry deviceRegistry,
            GatewayConfig config,
            GatewayStats stats,
            MessagePayloadMapper payloadMapper,
            Clock clock) {
        this.deviceRegistry = Objects.requireNonNull(deviceRegistry);
        this.config = Objects.requireNonNull(config);
        this.stats = Objects.requireNonNull(stats);
        this.payloadMapper = Objects.requireNonNull(payloadMapper);
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * Called once after a TCP connection is accepted.
     */
    public void onConnectionAccepted(DeviceConnection connection) {

        Objects.requireNonNull(connection);

        String connectionId = requireConnectionId(connection);

        if (acceptedConnections.add(connectionId)) {
            stats.connectionAccepted();
        }
    }

    /**
     * Called once after a TCP connection has actually been closed.
     *
     * This method is idempotent for connection statistics.
     */
    public void onConnectionClosed(DeviceConnection connection) {

        if (connection == null) {
            return;
        }

        String connectionId = requireConnectionId(connection);

        String registeredDeviceId = registeredConnectionDevices.remove(connectionId);

        DeviceSession session = deviceRegistry
                .findByConnectionId(connectionId)
                .orElse(null);

        if (session != null) {
            session.markConnectionLost();
        }

        if (registeredDeviceId != null) {
            removePendingCommandsForConnection(connectionId);
        }

        if (acceptedConnections.remove(connectionId)) {

            stats.connectionClosed(
                    registeredDeviceId != null);
        }
    }

    /**
     * Allows a networking implementation to count malformed JSON
     * or invalid TCP frame errors that occur before Message creation.
     */
    public void recordProtocolError() {
        stats.protocolError();
    }

    /**
     * Processes one complete decoded message received from a device.
     *
     * The networking implementation must call onConnectionAccepted()
     * before passing messages to this method.
     */
    public MessageHandlingResult handle(
            Message message,
            DeviceConnection connection) throws IOException {

        Objects.requireNonNull(message, "Message must not be null");
        Objects.requireNonNull(connection, "Connection must not be null");

        String connectionId = requireConnectionId(connection);

        if (!acceptedConnections.contains(connectionId)) {
            throw new IllegalStateException(
                    "Connection must be accepted before handling messages");
        }

        stats.messageReceived();

        String envelopeError = validateEnvelope(message);

        if (envelopeError != null) {

            return reject(
                    message,
                    connection,
                    "INVALID_ENVELOPE",
                    envelopeError,
                    true,
                    true);
        }

        try {

            return switch (message.type()) {

                case REGISTER ->
                    handleRegistration(message, connection);

                case HEARTBEAT, METRIC, ALERT, ACK, DISCONNECT ->
                    handleRegisteredMessage(message, connection);

                case REGISTER_ACK, COMMAND ->
                    reject(
                            message,
                            connection,
                            "UNEXPECTED_MESSAGE_TYPE",
                            "The device sent a Gateway-to-device message",
                            true,
                            true);

                case ERROR ->
                    reject(
                            message,
                            connection,
                            "UNEXPECTED_MESSAGE_TYPE",
                            "ERROR messages are sent by the Gateway",
                            true,
                            false);
            };

        } catch (JsonProcessingException | IllegalArgumentException exception) {

            return reject(
                    message,
                    connection,
                    "INVALID_PAYLOAD",
                    "Invalid payload for message type " + message.type(),
                    true,
                    true);
        }
    }

    /**
     * Handles the first REGISTER message on a connection.
     */
    private MessageHandlingResult handleRegistration(
            Message message,
            DeviceConnection connection) throws IOException {

        if (deviceRegistry.findByConnectionId(connection.connectionId()).isPresent()) {

            return reject(
                    message,
                    connection,
                    "ALREADY_REGISTERED",
                    "This connection has already registered a device",
                    true,
                    true);
        }

        DeviceInfo deviceInfo = payloadMapper.fromPayload(
                MessageType.REGISTER,
                message.payload(),
                DeviceInfo.class);

        if (!connection.isOpen()) {
            return MessageHandlingResult.CLOSE_CONNECTION;
        }

        DeviceSession session = new DeviceSession(
                message.deviceId(),
                deviceInfo.deviceName(),
                connection,
                clock.instant());

        if (!deviceRegistry.register(session)) {

            return reject(
                    message,
                    connection,
                    "DEVICE_ALREADY_CONNECTED",
                    "Another open connection is using this device ID",
                    true,
                    true);
        }

        registeredConnectionDevices.put(
                connection.connectionId(),
                session.deviceId());

        RegistrationAckData acknowledgement = new RegistrationAckData(
                "ACCEPTED",
                config.heartbeatIntervalMillis());

        Message response = createMessage(
                message.messageId(),
                MessageType.REGISTER_ACK,
                message.deviceId(),
                acknowledgement);

        try {

            send(connection, response);

        } catch (IOException exception) {

            session.markConnectionLost();

            throw exception;
        }

        return MessageHandlingResult.CONTINUE;
    }

    /**
     * Handles messages from a registered device.
     */
    private MessageHandlingResult handleRegisteredMessage(
            Message message,
            DeviceConnection connection) throws IOException {

        DeviceSession session = deviceRegistry
                .findByConnectionId(connection.connectionId())
                .orElse(null);

        if (session == null) {

            return reject(
                    message,
                    connection,
                    "NOT_REGISTERED",
                    "The device must register before sending this message",
                    true,
                    true);
        }

        if (!session.deviceId().equals(message.deviceId())) {

            return reject(
                    message,
                    connection,
                    "DEVICE_ID_MISMATCH",
                    "The message device ID does not match this connection",
                    true,
                    true);
        }

        if (!session.isOnline()) {
            return MessageHandlingResult.CLOSE_CONNECTION;
        }

        Instant now = clock.instant();

        switch (message.type()) {

            case HEARTBEAT -> {

                payloadMapper.validateHeartbeatPayload(message.payload());

                session.updateLastSeen(now);

                return MessageHandlingResult.CONTINUE;
            }

            case METRIC -> {

                MetricData metrics = payloadMapper.fromPayload(
                        MessageType.METRIC,
                        message.payload(),
                        MetricData.class);

                session.updateMetrics(metrics, now);

                return MessageHandlingResult.CONTINUE;
            }

            case ALERT -> {

                AlertData alert = payloadMapper.fromPayload(
                        MessageType.ALERT,
                        message.payload(),
                        AlertData.class);

                session.updateAlert(alert, now);

                return MessageHandlingResult.CONTINUE;
            }

            case ACK -> {

                return handleAcknowledgement(
                        message,
                        connection,
                        session,
                        now);
            }

            case DISCONNECT -> {

                payloadMapper.fromPayload(
                        MessageType.DISCONNECT,
                        message.payload(),
                        DisconnectData.class);

                session.updateLastSeen(now);

                session.markDisconnected();

                removePendingCommandsForConnection(connection.connectionId());

                return MessageHandlingResult.CLOSE_CONNECTION;
            }

            default -> {

                return reject(
                        message,
                        connection,
                        "UNEXPECTED_MESSAGE_TYPE",
                        "Unexpected message type from a registered device",
                        true,
                        true);
            }
        }
    }

    /**
     * Validates and processes an ACK for a pending COMMAND.
     */
    private MessageHandlingResult handleAcknowledgement(
            Message message,
            DeviceConnection connection,
            DeviceSession session,
            Instant now) throws IOException {

        AcknowledgementData acknowledgement = payloadMapper.fromPayload(
                MessageType.ACK,
                message.payload(),
                AcknowledgementData.class);

        if (message.correlationId() == null ||
                message.correlationId().isBlank()) {

            return reject(
                    message,
                    connection,
                    "MISSING_CORRELATION_ID",
                    "ACK must reference the original COMMAND message",
                    true,
                    true);
        }

        PendingCommand pending = pendingCommands.get(
                message.correlationId());

        if (pending == null) {

            return reject(
                    message,
                    connection,
                    "UNKNOWN_OR_EXPIRED_COMMAND",
                    "No pending command matches this acknowledgement",
                    false,
                    true);
        }

        if (!pending.deviceId().equals(session.deviceId())
                || !pending.connectionId().equals(connection.connectionId())
                || !pending.commandId().equals(acknowledgement.commandId())) {

            return reject(
                    message,
                    connection,
                    "ACK_MISMATCH",
                    "Acknowledgement does not match the original command",
                    true,
                    true);
        }

        // Only the exact matching pending command can be removed.
        if (!pendingCommands.remove(message.correlationId(), pending)) {

            return reject(
                    message,
                    connection,
                    "DUPLICATE_ACK",
                    "This command has already been acknowledged",
                    false,
                    true);
        }

        session.updateAcknowledgement(acknowledgement, now);

        return MessageHandlingResult.CONTINUE;
    }

    /**
     * Sends a command to a specific online device.
     *
     * The returned messageId must be used as the correlationId
     * in the device's ACK message.
     */
    public Message sendCommand(
            String deviceId,
            String commandName) throws IOException {

        if (deviceId == null || deviceId.isBlank()) {
            throw new IllegalArgumentException(
                    "Device ID must not be empty");
        }

        // Remove expired entries before creating another command.
        expirePendingCommands(clock.instant());

        DeviceSession session = deviceRegistry
                .findOnlineById(deviceId)
                .orElseThrow(() -> new IllegalStateException(
                        "Device is not online: " + deviceId));

        String commandId = UUID.randomUUID().toString();

        CommandData commandData = new CommandData(
                commandId,
                commandName);

        Message commandMessage = createMessage(
                null,
                MessageType.COMMAND,
                deviceId,
                commandData);

        PendingCommand pending = new PendingCommand(
                deviceId,
                session.connection().connectionId(),
                commandId,
                clock.instant().plus(config.commandTimeout()));

        pendingCommands.put(commandMessage.messageId(), pending);

        try {

            send(session.connection(), commandMessage);

        } catch (IOException | RuntimeException exception) {

            pendingCommands.remove(commandMessage.messageId(), pending);

            throw exception;
        }

        return commandMessage;
    }

    /**
     * Removes commands whose acknowledgement timeout has expired.
     *
     * The Gateway implementation should call this periodically.
     * Returned entries can be logged or displayed in the console.
     */
    public List<ExpiredCommand> expirePendingCommands(Instant now) {

        Objects.requireNonNull(now);

        List<ExpiredCommand> expired = new ArrayList<>();

        pendingCommands.forEach((messageId, pending) -> {

            if (!now.isBefore(pending.expiresAt())) {

                if (pendingCommands.remove(messageId, pending)) {

                    expired.add(
                            new ExpiredCommand(
                                    messageId,
                                    pending.deviceId(),
                                    pending.commandId(),
                                    pending.expiresAt()));
                }
            }
        });

        return List.copyOf(expired);
    }

    public int getPendingCommandCount() {
        return pendingCommands.size();
    }

    public GatewayStatsSnapshot getStatsSnapshot() {
        return stats.snapshot();
    }

    private void removePendingCommandsForConnection(String connectionId) {

        pendingCommands.entrySet().removeIf(entry -> entry.getValue().connectionId().equals(connectionId));
    }

    private Message createMessage(
            String correlationId,
            MessageType type,
            String deviceId,
            Object payloadData) {

        return new Message(
                UUID.randomUUID().toString(),
                correlationId,
                type,
                deviceId,
                clock.millis(),
                payloadMapper.toPayload(type, payloadData));
    }

    /**
     * Passes the message to the connection.
     *
     * For NIO, successful return means the message has been accepted
     * into its outbound queue, not necessarily fully written to the socket.
     */
    private void send(
            DeviceConnection connection,
            Message message) throws IOException {

        if (!connection.isOpen()) {
            throw new IOException("Device connection is closed");
        }

        connection.send(
                message,
                stats::messageSent);
    }

    private MessageHandlingResult reject(
            Message incoming,
            DeviceConnection connection,
            String errorCode,
            String description,
            boolean closeConnection,
            boolean sendErrorResponse) throws IOException {

        stats.protocolError();

        if (sendErrorResponse && connection.isOpen()) {
            sendError(incoming, connection, errorCode, description);
        }

        return closeConnection
                ? MessageHandlingResult.CLOSE_CONNECTION
                : MessageHandlingResult.CONTINUE;
    }

    private void sendError(
            Message incoming,
            DeviceConnection connection,
            String errorCode,
            String description) throws IOException {

        String deviceId = incoming.deviceId();

        if (deviceId == null || deviceId.isBlank()) {
            deviceId = "UNKNOWN";
        }

        String correlationId = isUuid(incoming.messageId())
                ? incoming.messageId()
                : null;

        ErrorData errorData = new ErrorData(
                errorCode,
                description);

        Message errorMessage = createMessage(
                correlationId,
                MessageType.ERROR,
                deviceId,
                errorData);

        send(connection, errorMessage);
    }

    private String validateEnvelope(Message message) {

        if (!isUuid(message.messageId())) {
            return "Message ID must be a valid UUID";
        }

        if (message.correlationId() != null &&
                !isUuid(message.correlationId())) {
            return "Correlation ID must be null or a valid UUID";
        }

        if (message.type() == null) {
            return "Message type is required";
        }

        if (message.deviceId() == null ||
                message.deviceId().isBlank()) {
            return "Device ID is required";
        }

        if (message.timestamp() <= 0) {
            return "Timestamp must be a positive Unix epoch millisecond value";
        }

        if (message.payload() == null ||
                !message.payload().isObject()) {
            return "Payload must be a JSON object";
        }

        return null;
    }

    private String requireConnectionId(DeviceConnection connection) {

        String connectionId = connection.connectionId();

        if (connectionId == null || connectionId.isBlank()) {
            throw new IllegalArgumentException(
                    "Connection ID must not be empty");
        }

        return connectionId;
    }

    private record PendingCommand(
            String deviceId,
            String connectionId,
            String commandId,
            Instant expiresAt) {
    }

    private boolean isUuid(String value) {

        if (value == null) {
            return false;
        }

        try {
            return UUID.fromString(value)
                    .toString()
                    .equalsIgnoreCase(value);

        } catch (IllegalArgumentException exception) {
            return false;
        }
    }
}
