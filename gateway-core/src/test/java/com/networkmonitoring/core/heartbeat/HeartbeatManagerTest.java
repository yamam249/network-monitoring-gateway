
package com.networkmonitoring.core.heartbeat;

import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.connection.DeviceConnection;
import com.networkmonitoring.core.device.DeviceSession;
import com.networkmonitoring.core.device.DeviceStatus;
import com.networkmonitoring.core.registry.DeviceRegistry;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatManagerTest {

    @Test
    void shouldMarkDeviceOfflineAfterHeartbeatTimeout() {

        Instant registeredAt =
                Instant.parse("2026-12-02T10:00:00Z");

        FakeConnection connection =
                new FakeConnection("connection-001");

        DeviceSession session = new DeviceSession(
                "NODE-001",
                "Production Server",
                connection,
                registeredAt
        );

        DeviceRegistry registry = new DeviceRegistry();

        assertTrue(registry.register(session));

        GatewayConfig config = new GatewayConfig(
                8080,
                Duration.ofSeconds(5),
                Duration.ofSeconds(15),
                Duration.ofSeconds(10)
        );

        HeartbeatManager manager =
                new HeartbeatManager(registry, config);

        // Exactly 15 seconds after the last activity.
        Instant afterTimeout = registeredAt.plusSeconds(15);

        List<DeviceSession> inactive =
                manager.markInactiveDevices(afterTimeout);

        assertEquals(1, inactive.size());

        assertEquals(DeviceStatus.OFFLINE, session.status());

        // The manager marks the device offline but does not
        // close its socket. The Gateway adapter owns that action.
        assertTrue(connection.isOpen());
    }

    private static class FakeConnection implements DeviceConnection {

        private final String id;

        private boolean open = true;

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
        }

        @Override
        public void close() {
            open = false;
        }
    }
}
