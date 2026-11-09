
package com.networkmonitoring.core.handler;

import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.common.message.MessageType;
import com.networkmonitoring.common.model.DeviceInfo;
import com.networkmonitoring.common.protocol.MessagePayloadMapper;

import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.connection.DeviceConnection;
import com.networkmonitoring.core.registry.DeviceRegistry;
import com.networkmonitoring.core.stats.GatewayStats;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class GatewayMessageHandlerTest {

    @Test
    void shouldExpireCommandWithoutAcknowledgement() throws IOException {

        Instant now = Instant.parse("2026-12-02T10:00:00Z");

        Clock clock = Clock.fixed(now, ZoneOffset.UTC);

        GatewayConfig config = new GatewayConfig(
                8080,
                Duration.ofSeconds(5),
                Duration.ofSeconds(15),
                Duration.ofSeconds(2));

        DeviceRegistry registry = new DeviceRegistry();

        GatewayStats stats = new GatewayStats();

        MessagePayloadMapper mapper = new MessagePayloadMapper();

        GatewayMessageHandler handler = new GatewayMessageHandler(
                registry,
                config,
                stats,
                mapper,
                clock);

        FakeConnection connection = new FakeConnection("connection-001");

        handler.onConnectionAccepted(connection);

        // Register the device before sending a command.
        Message registerMessage = new Message(
                UUID.randomUUID().toString(),
                null,
                MessageType.REGISTER,
                "NODE-001",
                now.toEpochMilli(),
                mapper.toPayload(
                        MessageType.REGISTER,
                        new DeviceInfo("Production Server")));

        MessageHandlingResult result = handler.handle(
                registerMessage,
                connection);

        assertEquals(MessageHandlingResult.CONTINUE, result);

        // Send a command. The device does not send an ACK.
        Message command = handler.sendCommand(
                "NODE-001",
                "GET_STATUS");

        assertEquals(1, handler.getPendingCommandCount());

        // Advance beyond the configured two-second timeout.
        Instant later = now.plusSeconds(3);

        List<ExpiredCommand> expired = handler.expirePendingCommands(later);

        assertEquals(1, expired.size());

        assertEquals(command.messageId(), expired.get(0).messageId());

        assertEquals("NODE-001", expired.get(0).deviceId());

        assertEquals(0, handler.getPendingCommandCount());

        // Simulate the networking adapter closing the connection.
        connection.close();

        handler.onConnectionClosed(connection);

        // Calling the callback a second time must not double-count it.
        handler.onConnectionClosed(connection);

        assertEquals(0, handler.getStatsSnapshot().currentlyActive());

        assertEquals(1, handler.getStatsSnapshot().disconnectedDevices());
    }

    private static class FakeConnection implements DeviceConnection {

        private final String id;
        private boolean open = true;

        private final List<Message> sentMessages = new ArrayList<>();

        FakeConnection(String id) {
            this.id = id;
        }

        @Override
        public String connectionId() {
            return id;
        }

        @Override
        public String remoteAddress() {
            return "localhost";
        }

        @Override
        public boolean isOpen() {
            return open;
        }

        @Override
        public void send(Message message, Runnable onSent) throws IOException {

            if (!open) {
                throw new IOException("Connection is closed");
            }

            sentMessages.add(message);
            onSent.run();
        }

        @Override
        public void close() {
            open = false;
        }
    }
}
