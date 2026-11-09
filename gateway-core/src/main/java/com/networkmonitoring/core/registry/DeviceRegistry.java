
package com.networkmonitoring.core.registry;

import com.networkmonitoring.core.device.DeviceSession;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;

public class DeviceRegistry {

    private final ConcurrentMap<String, DeviceSession> devices =
            new ConcurrentHashMap<>();

    /**
     * Registers a device.
     *
     * A device ID cannot be used by another connection while
     * its previous TCP connection is still open.
     *
     * A closed previous connection can be replaced.
     */
    public boolean register(DeviceSession session) {

        if (session == null) {
            throw new IllegalArgumentException(
                    "Device session must not be null"
            );
        }

        if (!session.connection().isOpen()) {
            throw new IllegalArgumentException(
                    "Cannot register a session with a closed connection"
            );
        }

        AtomicBoolean registered = new AtomicBoolean(false);

        devices.compute(session.deviceId(), (deviceId, existing) -> {

            if (existing == null) {

                registered.set(true);

                return session;
            }

            // An old connection must actually be closed before
            // another connection can use the same device ID.
            if (!existing.connection().isOpen()) {

                existing.markConnectionLost();

                registered.set(true);

                return session;
            }

            // The existing connection is still open.
            return existing;
        });

        return registered.get();
    }

    public Optional<DeviceSession> findById(String deviceId) {

        return Optional.ofNullable(devices.get(deviceId));
    }

    public Optional<DeviceSession> findOnlineById(String deviceId) {

        return findById(deviceId)
                .filter(DeviceSession::isOnline);
    }

    public Optional<DeviceSession> findByConnectionId(
            String connectionId
    ) {

        if (connectionId == null || connectionId.isBlank()) {
            return Optional.empty();
        }

        return devices.values()
                .stream()
                .filter(session -> session.connection()
                        .connectionId()
                        .equals(connectionId))
                .findFirst();
    }

    public List<DeviceSession> getAllSessions() {

        return List.copyOf(devices.values());
    }

    public List<DeviceSession> getOnlineSessions() {

        return devices.values()
                .stream()
                .filter(DeviceSession::isOnline)
                .toList();
    }

    public int getOnlineDeviceCount() {

        return (int) devices.values()
                .stream()
                .filter(DeviceSession::isOnline)
                .count();
    }
}
