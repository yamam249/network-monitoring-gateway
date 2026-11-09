
package com.networkmonitoring.core.registry;

import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.core.connection.DeviceConnection;
import com.networkmonitoring.core.device.DeviceSession;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class DeviceRegistryTest {

    @Test
    void shouldRejectReplacementWhileOldConnectionIsOpen()
            throws IOException {

        DeviceRegistry registry = new DeviceRegistry();

        FakeConnection oldConnection =
                new FakeConnection("connection-old");

        DeviceSession oldSession = new DeviceSession(
                "NODE-001",
                "Production Server",
                oldConnection,
                Instant.now()
        );

        assertTrue(registry.register(oldSession));

        // Simulate heartbeat timeout.
        assertTrue(oldSession.markOffline());

        FakeConnection newConnection =
                new FakeConnection("connection-new");

        DeviceSession newSession = new DeviceSession(
                "NODE-001",
                "Production Server",
                newConnection,
                Instant.now()
        );

        // The old TCP connection is still open.
        assertFalse(registry.register(newSession));

        // Now the old connection really closes.
        oldConnection.close();

        // The same device ID can now reconnect.
        assertTrue(registry.register(newSession));

        assertSame(
                newSession,
                registry.findById("NODE-001").orElseThrow()
        );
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
