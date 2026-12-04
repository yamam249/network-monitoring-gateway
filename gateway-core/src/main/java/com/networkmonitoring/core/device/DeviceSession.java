
package com.networkmonitoring.core.device;

import com.networkmonitoring.common.model.AcknowledgementData;
import com.networkmonitoring.common.model.AlertData;
import com.networkmonitoring.common.model.MetricData;
import com.networkmonitoring.core.connection.DeviceConnection;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

public class DeviceSession {

    private final String deviceId;
    private final String deviceName;
    private final DeviceConnection connection;
    private final Instant registeredAt;

    private final AtomicReference<Instant> lastSeenAt;

    private final AtomicReference<DeviceStatus> status;

    private final AtomicReference<MetricData> latestMetrics =
            new AtomicReference<>();

    private final AtomicReference<AlertData> latestAlert =
            new AtomicReference<>();

    private final AtomicReference<AcknowledgementData> latestAcknowledgement =
            new AtomicReference<>();

    public DeviceSession(
            String deviceId,
            String deviceName,
            DeviceConnection connection,
            Instant registeredAt
    ) {

        if (deviceId == null || deviceId.isBlank()) {
            throw new IllegalArgumentException(
                    "Device ID must not be empty"
            );
        }

        if (deviceName == null || deviceName.isBlank()) {
            throw new IllegalArgumentException(
                    "Device name must not be empty"
            );
        }

        this.deviceId = deviceId;
        this.deviceName = deviceName;
        this.connection = Objects.requireNonNull(connection);
        this.registeredAt = Objects.requireNonNull(registeredAt);

        this.lastSeenAt = new AtomicReference<>(registeredAt);

        this.status = new AtomicReference<>(DeviceStatus.ONLINE);
    }

    public String deviceId() {
        return deviceId;
    }

    public String deviceName() {
        return deviceName;
    }

    public DeviceConnection connection() {
        return connection;
    }

    public Instant registeredAt() {
        return registeredAt;
    }

    public Instant lastSeenAt() {
        return lastSeenAt.get();
    }

    public DeviceStatus status() {
        return status.get();
    }

    public MetricData latestMetrics() {
        return latestMetrics.get();
    }

    public AlertData latestAlert() {
        return latestAlert.get();
    }

    public AcknowledgementData latestAcknowledgement() {
        return latestAcknowledgement.get();
    }

    public boolean isOnline() {
        return status.get() == DeviceStatus.ONLINE
                && connection.isOpen();
    }

    /**
     * Updates the last-seen time without allowing it to move backwards.
     */
    public void updateLastSeen(Instant timestamp) {

        Objects.requireNonNull(timestamp);

        lastSeenAt.accumulateAndGet(
                timestamp,
                (current, candidate) ->
                        candidate.isAfter(current) ? candidate : current
        );
    }

    public void updateMetrics(
            MetricData metrics,
            Instant timestamp
    ) {

        latestMetrics.set(Objects.requireNonNull(metrics));

        updateLastSeen(timestamp);
    }

    public void updateAlert(
            AlertData alert,
            Instant timestamp
    ) {

        latestAlert.set(Objects.requireNonNull(alert));

        updateLastSeen(timestamp);
    }

    public void updateAcknowledgement(
            AcknowledgementData acknowledgement,
            Instant timestamp
    ) {

        latestAcknowledgement.set(
                Objects.requireNonNull(acknowledgement)
        );

        updateLastSeen(timestamp);
    }

    /**
     * Marks an ONLINE device as OFFLINE after heartbeat timeout.
     */
    public boolean markOffline() {

        return status.compareAndSet(
                DeviceStatus.ONLINE,
                DeviceStatus.OFFLINE
        );
    }

    /**
     * Marks an ONLINE device as gracefully disconnected.
     * Does not overwrite another terminal state.
     */
    public boolean markDisconnected() {

        return status.compareAndSet(
                DeviceStatus.ONLINE,
                DeviceStatus.DISCONNECTED
        );
    }

    /**
     * Marks an ONLINE device as unexpectedly disconnected.
     *
     * OFFLINE is preserved when the connection is closed because
     * of a heartbeat timeout.
     */
    public boolean markConnectionLost() {

        return status.compareAndSet(
                DeviceStatus.ONLINE,
                DeviceStatus.CONNECTION_LOST
        );
    }
}
