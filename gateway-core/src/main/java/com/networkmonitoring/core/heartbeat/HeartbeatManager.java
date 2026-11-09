package com.networkmonitoring.core.heartbeat;

import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.device.DeviceSession;
import com.networkmonitoring.core.registry.DeviceRegistry;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class HeartbeatManager {

    private final DeviceRegistry deviceRegistry;

    private final GatewayConfig config;

    public HeartbeatManager(
            DeviceRegistry deviceRegistry,
            GatewayConfig config
    ) {

        this.deviceRegistry = Objects.requireNonNull(deviceRegistry);
        this.config = Objects.requireNonNull(config);
    }

    /**
     * Finds online devices whose last activity exceeded
     * the configured heartbeat timeout.
     *
     * Marks those devices OFFLINE and returns their sessions.
     */
    public List<DeviceSession> markInactiveDevices(Instant now) {

        Objects.requireNonNull(now);

        List<DeviceSession> inactiveDevices = new ArrayList<>();

        for (DeviceSession session :
                deviceRegistry.getOnlineSessions()) {

            Instant expirationTime = session.lastSeenAt()
                    .plus(config.heartbeatTimeout());

            if (!now.isBefore(expirationTime)) {

                if (session.markOffline()) {
                    inactiveDevices.add(session);
                }
            }
        }

        return List.copyOf(inactiveDevices);
    }
}