
package com.networkmonitoring.common.model;

public record RegistrationAckData(
        String status,
        long heartbeatIntervalMs
) {

    public RegistrationAckData {

        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException(
                    "Registration status must not be empty"
            );
        }

        if (heartbeatIntervalMs <= 0) {
            throw new IllegalArgumentException(
                    "Heartbeat interval must be positive"
            );
        }
    }
}
